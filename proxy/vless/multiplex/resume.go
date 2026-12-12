package multiplex

// VLESS multiplex session resume: carrier-independent logical session.
// Lock order: sendMu -> flushMu -> mu -> tx.mu / ackRecvMu; rsMu -> hsMu; liveRegMu is leaf-only.

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	goerrors "errors"
	"hash/crc32"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/common/bitmask"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/serial"
)

// --- Policy & Registry ---

const (
	SessionStatusResume SessionStatus = 0x05
	SessionStatusAck    SessionStatus = 0x06
)

type nonParkableError struct{ err error }

func (e *nonParkableError) Error() string { return e.err.Error() }
func (e *nonParkableError) Unwrap() error { return e.err }

func nonParkable(err error) error {
	if err == nil {
		return nil
	}
	return &nonParkableError{err: err}
}

func isNonParkable(err error) bool {
	var npe *nonParkableError
	return goerrors.As(err, &npe)
}

// ResumePolicy configures opt-in session resume. Zero value = disabled.
type ResumePolicy struct {
	Enabled         bool
	SuspendTimeout  time.Duration
	MaxStreamBuffer int64
	MaxWorkerBuffer int64
	AckEveryMs      int64
	RedialDelays    []time.Duration
	NoV2CacheTTL    time.Duration
	AckTimeout      time.Duration
}

func DefaultResumePolicy() ResumePolicy {
	return ResumePolicy{
		Enabled:         true,
		SuspendTimeout:  10 * time.Second,
		MaxStreamBuffer: 512 * 1024,
		MaxWorkerBuffer: 4 * 1024 * 1024,
		AckEveryMs:      500,
		RedialDelays:    []time.Duration{500 * time.Millisecond, time.Second, 2 * time.Second},
		NoV2CacheTTL:    10 * time.Minute,
		AckTimeout:      8 * time.Second,
	}
}

func DisabledPolicy() ResumePolicy {
	return ResumePolicy{Enabled: false}
}

var (
	resumeRegistryMu sync.RWMutex
	resumeByTag      = make(map[string]ResumePolicy)
)

func RegisterResumePolicy(tag string, p ResumePolicy) {
	if tag == "" {
		return
	}
	resumeRegistryMu.Lock()
	defer resumeRegistryMu.Unlock()
	resumeByTag[tag] = p
}

func UnregisterResumePolicy(tag string) {
	if tag == "" {
		return
	}
	resumeRegistryMu.Lock()
	defer resumeRegistryMu.Unlock()
	delete(resumeByTag, tag)
}

func LookupResumePolicy(tag string) ResumePolicy {
	resumeRegistryMu.RLock()
	defer resumeRegistryMu.RUnlock()
	if p, ok := resumeByTag[tag]; ok {
		return p
	}
	return DisabledPolicy()
}

// tokenString renders a short non-secret prefix for logs.
func tokenString(t [16]byte) string {
	const hex = "0123456789abcdef"
	var b [8]byte
	for i := 0; i < 4; i++ {
		b[i*2] = hex[t[i]>>4]
		b[i*2+1] = hex[t[i]&0x0f]
	}
	return string(b[:])
}

func NewToken() ([16]byte, error) {
	var t [16]byte
	_, err := rand.Read(t[:])
	return t, err
}

func CountedStatus(s SessionStatus) bool {
	switch s {
	case SessionStatusNew, SessionStatusKeep, SessionStatusEnd:
		return true
	default:
		return false
	}
}

func validateRebind(entryTx, entryEpoch uint64, entryUser string, rp ResumePayload, user string) error {
	if entryUser != user {
		return errors.New("resume user mismatch")
	}
	if rp.Epoch <= entryEpoch {
		return errors.New("stale resume epoch")
	}
	if rp.RxCount > entryTx {
		return errors.New("resume count beyond sent")
	}
	return nil
}

func halfOpenTripped(unacked int64, idle, age, timeout time.Duration) bool {
	return unacked > 0 && idle > timeout && age > timeout
}

// tokenDone is a close-once token-scoped lifetime channel shared across rebinds.
type tokenDone struct {
	mu     sync.Mutex
	ch     chan struct{}
	closed bool
}

func newTokenDone() *tokenDone {
	return &tokenDone{ch: make(chan struct{})}
}

func (t *tokenDone) wait() <-chan struct{} { return t.ch }

func (t *tokenDone) close() {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.closed {
		t.closed = true
		close(t.ch)
	}
}

// Counter tracks one direction of the cumulative frame count.
type Counter struct {
	mu sync.Mutex
	n  uint64
}

func (c *Counter) Next() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.n++
	return c.n
}

func (c *Counter) Value() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n
}

func (c *Counter) Set(v uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.n = v
}

// --- Wire Codec & Hash ---

type ResumePayload struct {
	Token   [16]byte
	Epoch   uint64
	RxCount uint64
	Hash    uint64
	HasHash bool // wire presence only
}

type AckPayload struct {
	RxCount uint64
	Hash    uint64
	HasHash bool // wire presence only
}

const (
	resumePayloadLen    = 16 + 8 + 8 + 8
	minResumePayloadLen = 16 + 8 + 8
	ackPayloadLen       = 8 + 8
	minAckPayloadLen    = 8
)

func encodeResume(p ResumePayload) *buf.Buffer {
	size := minResumePayloadLen
	if p.HasHash {
		size = resumePayloadLen
	}
	b := buf.New()
	b.Extend(int32(size))
	copy(b.BytesTo(16), p.Token[:])
	binary.BigEndian.PutUint64(b.BytesRange(16, 24), p.Epoch)
	binary.BigEndian.PutUint64(b.BytesRange(24, 32), p.RxCount)
	if p.HasHash {
		binary.BigEndian.PutUint64(b.BytesRange(32, 40), p.Hash)
	}
	return b
}

func decodeResume(p []byte) (ResumePayload, error) {
	var r ResumePayload
	if len(p) < minResumePayloadLen {
		return r, errors.New("short resume payload: ", len(p))
	}
	copy(r.Token[:], p[:16])
	r.Epoch = binary.BigEndian.Uint64(p[16:24])
	r.RxCount = binary.BigEndian.Uint64(p[24:32])
	if len(p) >= resumePayloadLen {
		r.Hash = binary.BigEndian.Uint64(p[32:40])
		r.HasHash = true
	}
	return r, nil
}

func encodeAck(p AckPayload) *buf.Buffer {
	size := minAckPayloadLen
	if p.HasHash {
		size = ackPayloadLen
	}
	b := buf.New()
	b.Extend(int32(size))
	binary.BigEndian.PutUint64(b.BytesRange(0, 8), p.RxCount)
	if p.HasHash {
		binary.BigEndian.PutUint64(b.BytesRange(8, 16), p.Hash)
	}
	return b
}

func decodeAck(p []byte) (AckPayload, error) {
	var a AckPayload
	if len(p) < minAckPayloadLen {
		return a, errors.New("short ack payload: ", len(p))
	}
	a.RxCount = binary.BigEndian.Uint64(p[:8])
	if len(p) >= ackPayloadLen {
		a.Hash = binary.BigEndian.Uint64(p[8:16])
		a.HasHash = true
	}
	return a, nil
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

func writeControlFrame(writer buf.Writer, status SessionStatus, payload *buf.Buffer) error {
	meta := FrameMetadata{SessionStatus: status}
	meta.Option.Set(OptionData)
	return writeMetaWithFrame(writer, meta, buf.MultiBuffer{payload})
}

func sendResume(writer buf.Writer, token [16]byte, epoch, rx, hash uint64) error {
	p := encodeResume(ResumePayload{Token: token, Epoch: epoch, RxCount: rx, Hash: hash, HasHash: true})
	return writeControlFrame(writer, SessionStatusResume, p)
}

func readControlFrame(reader io.Reader) ([]byte, error) {
	b, err := readBlock(reader, buf.Size, "control frame too large: ")
	if err != nil {
		if strings.Contains(err.Error(), "control frame too large") {
			return nil, nonParkable(err)
		}
		return nil, err
	}
	defer b.Release()
	raw := make([]byte, b.Len())
	copy(raw, b.Bytes())
	return raw, nil
}

func countedFrame(status SessionStatus, opt bitmask.Byte, metaLen int, netByte byte, hasNet bool) bool {
	switch status {
	case SessionStatusNew:
		return hasNet && netByte != byte(TargetNetworkUDP)
	case SessionStatusKeep:
		if !opt.Has(OptionData) {
			return false
		}
		if !opt.Has(OptionSeq) && opt.Has(OptionBulk) {
			return false
		}
		// OptionSeq places sequence bytes at offset 6, not a TargetNetwork byte.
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

func chainFP(prev, seq uint64, sid uint16, ln int, crc uint32) uint64 {
	h := prev
	mix := func(x uint64) {
		h ^= x
		h *= 1099511628211
	}
	mix(seq)
	mix(uint64(sid))
	mix(uint64(ln))
	mix(uint64(crc))
	return h
}

func fpDigest(mb buf.MultiBuffer) (int, uint32) {
	if mb == nil {
		return 0, 0
	}
	h := crc32.NewIEEE()
	ln := 0
	for _, b := range mb {
		by := b.Bytes()
		ln += len(by)
		h.Write(by)
	}
	return ln, h.Sum32()
}

// --- rxState & v2Ban ---

// rxState tracks admitted frame count, seal state, reader generation, and rolling hash tip.
type rxState struct {
	mu     sync.Mutex
	n      uint64
	sealed bool
	gen    uint64
	tip    uint64
}

func (r *rxState) admit(gen uint64, counted bool, sid uint16, mb buf.MultiBuffer) (uint64, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.sealed || gen != r.gen {
		if gen != r.gen {
			traceAdmitGenMismatch(gen, r.gen, r.sealed)
		}
		return r.n, false
	}
	if counted {
		r.n++
		ln, crc := fpDigest(mb)
		r.tip = chainFP(r.tip, r.n, sid, ln, crc)
	}
	return r.n, true
}

func (r *rxState) seal() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sealed = true
}

func (r *rxState) sealAndSnapshot() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sealed = true
	return r.n
}

func (r *rxState) tipSnapshot() (uint64, uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.n, r.tip
}

func (r *rxState) restore(n, tip uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.n = n
	r.tip = tip
	r.sealed = false
}

func (r *rxState) newGeneration() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gen++
	r.sealed = false
	return r.gen
}

func (r *rxState) generation() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.gen
}

func (r *rxState) value() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.n
}

func (r *rxState) Value() uint64 { return r.value() }

var (
	noV2Mu    sync.RWMutex
	noV2Until = make(map[string]time.Time)

	v2FailMu sync.Mutex
	v2Fails  = make(map[string]int)
)

func isV2Banned(host string) bool {
	noV2Mu.RLock()
	defer noV2Mu.RUnlock()
	if until, ok := noV2Until[host]; ok {
		return time.Now().Before(until)
	}
	return false
}

func v2BanKey(tag string, target net.Address) string {
	return tag + "\x00" + target.String()
}

func banV2(host string, ttl time.Duration) {
	if ttl <= 0 {
		ttl = 10 * time.Minute
	}
	noV2Mu.Lock()
	defer noV2Mu.Unlock()
	noV2Until[host] = time.Now().Add(ttl)
}

func recordV2Fail(key string) int {
	v2FailMu.Lock()
	defer v2FailMu.Unlock()
	v2Fails[key]++
	return v2Fails[key]
}

func clearV2Fails(key string) {
	v2FailMu.Lock()
	defer v2FailMu.Unlock()
	delete(v2Fails, key)
}

func shouldFallbackV1(connected, sawReply bool, age time.Duration) bool {
	return connected && !sawReply && age < 5*time.Second
}

// --- carrierGate ---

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

	// sendMu serializes store+forward so wire order matches seq order; ack/flush never take sendMu.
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
	onCarrierError func(uint64)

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

func resetSignal(ch *chan struct{}) {
	close(*ch)
	*ch = make(chan struct{})
}

func (g *carrierGate) notifyAck() {
	g.mu.Lock()
	resetSignal(&g.ackCh)
	g.mu.Unlock()
}

func (g *carrierGate) notifyResume() {
	g.mu.Lock()
	resetSignal(&g.resumeCh)
	g.mu.Unlock()
}

func (g *carrierGate) swapDone(done <-chan struct{}) {
	g.mu.Lock()
	g.done = done
	resetSignal(&g.ackCh)
	resetSignal(&g.resumeCh)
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

func (g *carrierGate) swapTargetIfSuspended(t buf.Writer) (uint64, bool) {
	g.mu.Lock()
	if !g.suspended {
		g.mu.Unlock()
		return 0, false
	}
	g.target = t
	ep := g.targetEpoch.Add(1)
	g.mu.Unlock()
	return ep, true
}

func (g *carrierGate) gateLabel() string {
	if s, ok := g.label.Load().(string); ok {
		return s
	}
	return "?"
}

func (g *carrierGate) SetLabel(s string) { g.label.Store(s) }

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
	resetSignal(&g.ackCh)
	resetSignal(&g.resumeCh)
	g.mu.Unlock()
	g.touchAckTime()
	return true
}

func (g *carrierGate) frameAtLocked(seq uint64) (*retainedFrame, bool) {
	if len(g.frames) == 0 {
		return nil, false
	}
	first := g.frames[0].seq
	if seq < first {
		return nil, false
	}
	if idx := seq - first; idx < uint64(len(g.frames)) && g.frames[idx].seq == seq {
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
	var sid uint16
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

func rawToMultiBuffer(raw []byte) buf.MultiBuffer {
	if len(raw) <= buf.Size {
		return buf.MultiBuffer{buf.FromBytes(raw)}
	}
	mb := make(buf.MultiBuffer, 0, (len(raw)+buf.Size-1)/buf.Size)
	for len(raw) > 0 {
		n := min(len(raw), buf.Size)
		mb = append(mb, buf.FromBytes(raw[:n]))
		raw = raw[n:]
	}
	return mb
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
		hasHandler := g.onCarrierError != nil
		g.mu.Unlock()
		raw, ok := g.rawCopyOf(seq)
		if !ok {
			g.flushMu.Unlock()
			return nil
		}
		if err := target.WriteMultiBuffer(rawToMultiBuffer(raw)); err != nil {
			g.flushMu.Unlock()
			if !hasHandler {
				return err
			}
			g.requestSuspendForEpoch(epoch)
			continue
		}
		traceWriteCount(epoch, seq)
		g.flushMu.Unlock()
		return nil
	}
}

func (g *carrierGate) setOnCarrierError(f func(uint64)) {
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
		ackCh, done := g.ackCh, g.done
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

// Spawn off-stack to avoid lock-order inversion with sendMu held by callers.
func (g *carrierGate) requestSuspendForEpoch(epoch uint64) {
	g.mu.Lock()
	if g.targetEpoch.Load() != epoch {
		g.mu.Unlock()
		return
	}
	f := g.onCarrierError
	var nextEpoch uint64
	if f != nil {
		g.suspended = true
		nextEpoch = g.targetEpoch.Add(1)
	}
	g.mu.Unlock()
	if f != nil {
		go f(nextEpoch)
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
		resumeCh, done := g.resumeCh, g.done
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
	g.flushMu.Lock()
	g.mu.Lock()
	if g.isDoneLocked() {
		g.mu.Unlock()
		g.flushMu.Unlock()
		buf.ReleaseMulti(mb)
		return io.ErrClosedPipe
	}
	if g.suspended {
		g.mu.Unlock()
		g.flushMu.Unlock()
		buf.ReleaseMulti(mb)
		return nil
	}
	target := g.target
	epoch := g.targetEpoch.Load()
	hasHandler := g.onCarrierError != nil
	g.mu.Unlock()
	err := target.WriteMultiBuffer(mb)
	g.flushMu.Unlock()
	if err != nil && hasHandler {
		g.requestSuspendForEpoch(epoch)
		return nil
	}
	return err
}

func (g *carrierGate) recordPendingAckLocked(rx, h uint64) {
	if !g.hasPending || rx > g.pendingAck {
		g.pendingAck = rx
		g.pendingHash = h
		g.hasPending = true
	}
}

// writeAck schedules Ack{rx, hash} on a coalescing emitter off the reader loop.
func (g *carrierGate) writeAck(rx, h uint64) {
	g.mu.Lock()
	if g.isDoneLocked() {
		g.mu.Unlock()
		return
	}
	if g.suspended {
		g.recordPendingAckLocked(rx, h)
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
		g.flushMu.Lock()
		g.mu.Lock()
		if g.isDoneLocked() || !g.ackEmitPending {
			g.ackEmitRunning = false
			g.mu.Unlock()
			g.flushMu.Unlock()
			return
		}
		if g.suspended {
			g.recordPendingAckLocked(g.ackEmitRx, g.ackEmitHash)
			g.ackEmitPending = false
			g.ackEmitRunning = false
			g.mu.Unlock()
			g.flushMu.Unlock()
			return
		}
		rx, h := g.ackEmitRx, g.ackEmitHash
		g.ackEmitPending = false
		target := g.target
		g.mu.Unlock()

		payload := encodeAck(AckPayload{RxCount: rx, Hash: h, HasHash: true})
		if err := writeControlFrame(target, SessionStatusAck, payload); err != nil {
			g.mu.Lock()
			if g.suspended {
				g.recordPendingAckLocked(rx, h)
			}
			g.mu.Unlock()
		}
		g.flushMu.Unlock()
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
	var frames [][]byte
	var fseqs []uint64
	maxSent := peerRx
	for _, f := range g.frames {
		if f.seq > peerRx {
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
	errors.LogInfo(context.Background(), "multiplex resume: flush#", id, " ", g.gateLabel(), " peerRx ", peerRx, " fromSeq ", peerRx+1, " toSeq ", maxSent, " frames ", len(frames))
	traceLogFlush(id, g.gateLabel(), fseqs)
	restorePendingAck := func() {
		if !hasAck {
			return
		}
		g.mu.Lock()
		g.recordPendingAckLocked(ackToSend, ackHashToSend)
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
		if err := target.WriteMultiBuffer(rawToMultiBuffer(raw)); err != nil {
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

// Shared carrier helpers for Ack handling, drift check, half-open watchdog, and heartbeat.

func checkDrift(ctx context.Context, g *carrierGate, tokenStr string, rx, hash uint64) error {
	if g == nil {
		return nil
	}
	if ok, drift, local := g.verifyRxHash(rx, hash); drift {
		errors.LogWarning(ctx, "multiplex resume: RESUME DRIFT token ", tokenStr, " rx ", rx, " peer ", hash, " local ", local)
		return nonParkable(errors.New("resume content drift"))
	} else if !ok {
		errors.LogInfo(ctx, "multiplex resume: hash outside retained window, skipping drift check")
	}
	return nil
}

func (c *carrier) handleStatusAck(meta *FrameMetadata, reader *buf.BufferedReader, tokenStr string) error {
	if !meta.Option.Has(OptionData) {
		return nil
	}
	raw, err := readControlFrame(reader)
	if err != nil {
		return err
	}
	ap, err := decodeAck(raw)
	if err != nil {
		return nonParkable(err)
	}
	if g := c.gate.Load(); g != nil {
		if ap.RxCount > g.TxCount() {
			errors.LogWarning(context.Background(), "multiplex resume: ack count beyond sent token ", tokenStr, " rx ", ap.RxCount, " tx ", g.TxCount())
			return nonParkable(errors.New("ack count beyond sent"))
		}
		g.ack(ap.RxCount)
		if ap.HasHash {
			return checkDrift(context.Background(), g, tokenStr, ap.RxCount, ap.Hash)
		}
	}
	return nil
}

func (c *carrier) watchHalfOpen(timeout time.Duration, stop func() bool, onTrip func() bool) {
	if timeout <= 0 {
		timeout = 4 * time.Second
	}
	tick := min(2*time.Second, timeout/2)
	if tick < 50*time.Millisecond {
		tick = 50 * time.Millisecond
	}
	t := time.NewTicker(tick)
	defer t.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-t.C:
		}
		if stop != nil && stop() {
			return
		}
		g := c.gate.Load()
		if g == nil || g.isSuspended() || c.Closed() {
			continue
		}
		if halfOpenTripped(g.UnackedBytes(), time.Since(g.lastAckRecv()), g.unackedAge(), timeout) {
			if onTrip() {
				return
			}
		}
	}
}

func (c *carrier) ackHeartbeat(stop func() bool, skipSuspended bool) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-t.C:
		}
		if stop != nil && stop() {
			return
		}
		g := c.gate.Load()
		if g == nil || (skipSuspended && g.isSuspended()) || c.ActiveConnections() == 0 {
			continue
		}
		c.ackMu.mu.Lock()
		count, tip := c.rx.tipSnapshot()
		if count > c.ackMu.lastSent {
			c.ackMu.lastSent = count
		}
		c.ackMu.lastTime = time.Now()
		c.ackMu.mu.Unlock()
		g.writeAck(count, tip)
	}
}

// --- Handover Registry ---

type suspendedWorker struct {
	token      [16]byte
	epoch      uint64
	user       string
	sessions   map[uint16]*Session
	active     int
	oldCarrier *carrier
	tx         uint64
	rx         uint64
	tipRx      uint64
	gate       *carrierGate
	done       *tokenDone
	quiesced   <-chan struct{}
	parkedAt   time.Time
	expiresAt  time.Time
	deadline   time.Time
}

func (sw *suspendedWorker) refreshExpiry(now time.Time) {
	sw.expiresAt = now.Add(hsTTL)
	max := sw.deadline
	if max.IsZero() && !sw.parkedAt.IsZero() {
		max = sw.parkedAt.Add(hsMaxLifetime)
	}
	if !max.IsZero() && sw.expiresAt.After(max) {
		sw.expiresAt = max
	}
}

func closeParkedSessions(sw *suspendedWorker) {
	if sw == nil {
		return
	}
	if sw.done != nil {
		sw.done.close()
	}
	for _, s := range sw.sessions {
		if s != nil {
			s.abort()
		}
	}
	if sw.oldCarrier != nil {
		XTCPManager.detachCarrier(sw.oldCarrier)
		sw.oldCarrier = nil
	}
	sw.sessions = nil
	sw.active = 0
	sw.gate = nil
}

var (
	hsMu      sync.Mutex
	hsEntries = make(map[[16]byte]*suspendedWorker)
)

const (
	hsMaxEntries   = 1024
	hsTTL          = 10 * time.Second
	hsMaxLifetime  = 60 * time.Second
	hsPerUserQuota = 256
)

func hsPut(token [16]byte, sw *suspendedWorker) {
	hsMu.Lock()
	defer hsMu.Unlock()
	for {
		var oldest [16]byte
		var oldestExp time.Time
		mine, first := 0, true
		for k, v := range hsEntries {
			if v.user != sw.user || k == token {
				continue
			}
			mine++
			if first || v.expiresAt.Before(oldestExp) {
				oldest, oldestExp, first = k, v.expiresAt, false
			}
		}
		if mine < hsPerUserQuota {
			break
		}
		closeParkedSessions(hsEntries[oldest])
		delete(hsEntries, oldest)
	}
	now := time.Now()
	if len(hsEntries) >= hsMaxEntries {
		for k, v := range hsEntries {
			if now.After(v.expiresAt) {
				closeParkedSessions(v)
				delete(hsEntries, k)
			}
		}
		if len(hsEntries) >= hsMaxEntries {
			counts := make(map[string]int, 8)
			for _, v := range hsEntries {
				counts[v.user]++
			}
			var top string
			topN, first := 0, true
			for u, n := range counts {
				if first || n > topN {
					top, topN, first = u, n, false
				}
			}
			var oldest [16]byte
			var oldestExp time.Time
			ofirst := true
			for k, v := range hsEntries {
				if v.user != top {
					continue
				}
				if ofirst || v.expiresAt.Before(oldestExp) {
					oldest, oldestExp, ofirst = k, v.expiresAt, false
				}
			}
			if !ofirst {
				closeParkedSessions(hsEntries[oldest])
				delete(hsEntries, oldest)
			}
		}
		if len(hsEntries) >= hsMaxEntries {
			closeParkedSessions(sw)
			return
		}
	}
	if old, ok := hsEntries[token]; ok {
		closeParkedSessions(old)
	}
	sw.token = token
	if sw.parkedAt.IsZero() {
		sw.parkedAt = now
	}
	if sw.deadline.IsZero() {
		sw.deadline = sw.parkedAt.Add(hsMaxLifetime)
	}
	sw.refreshExpiry(now)
	hsEntries[token] = sw
	lazyJanitor()
}

func hsTake(token [16]byte) (*suspendedWorker, bool) {
	hsMu.Lock()
	defer hsMu.Unlock()
	sw, ok := hsEntries[token]
	if !ok {
		return nil, false
	}
	delete(hsEntries, token)
	if time.Now().After(sw.expiresAt) {
		closeParkedSessions(sw)
		return nil, false
	}
	return sw, true
}

func hsPeek(token [16]byte) (*suspendedWorker, bool) {
	hsMu.Lock()
	defer hsMu.Unlock()
	sw, ok := hsEntries[token]
	if !ok || time.Now().After(sw.expiresAt) {
		return nil, false
	}
	return sw, true
}

func hsAdopt(token [16]byte, validate func(*suspendedWorker) error) (*suspendedWorker, bool, error) {
	hsMu.Lock()
	defer hsMu.Unlock()
	sw, ok := hsEntries[token]
	if !ok {
		return nil, false, nil
	}
	now := time.Now()
	if now.After(sw.expiresAt) {
		closeParkedSessions(sw)
		delete(hsEntries, token)
		return nil, false, nil
	}
	if err := validate(sw); err != nil {
		sw.refreshExpiry(now)
		return nil, true, err
	}
	delete(hsEntries, token)
	return sw, true, nil
}

func hsPutBack(token [16]byte, sw *suspendedWorker) {
	hsMu.Lock()
	defer hsMu.Unlock()
	if len(hsEntries) >= hsMaxEntries {
		closeParkedSessions(sw)
		return
	}
	if old, ok := hsEntries[token]; ok {
		closeParkedSessions(old)
	}
	sw.refreshExpiry(time.Now())
	hsEntries[token] = sw
}

func sweepExpired() {
	hsMu.Lock()
	defer hsMu.Unlock()
	now := time.Now()
	for k, v := range hsEntries {
		if now.After(v.expiresAt) {
			closeParkedSessions(v)
			delete(hsEntries, k)
		}
	}
}

var janitorOnce sync.Once

func lazyJanitor() {
	janitorOnce.Do(func() {
		go func() {
			t := time.NewTicker(5 * time.Second)
			defer t.Stop()
			for range t.C {
				sweepExpired()
			}
		}()
	})
}

type liveEntry struct {
	w     *ServerWorker
	epoch uint64
	user  string
}

var (
	liveRegMu sync.Mutex
	liveReg   = make(map[[16]byte]liveEntry)
)

func liveRegAdd(token [16]byte, w *ServerWorker, epoch uint64, user string) {
	liveRegMu.Lock()
	defer liveRegMu.Unlock()
	if cur, ok := liveReg[token]; ok && cur.w != w && !cur.w.Closed() {
		if cur.user != user || epoch <= cur.epoch {
			return
		}
	}
	liveReg[token] = liveEntry{w: w, epoch: epoch, user: user}
}

func liveStaleFor(token [16]byte, epoch uint64, user string) *ServerWorker {
	liveRegMu.Lock()
	defer liveRegMu.Unlock()
	cur, ok := liveReg[token]
	if !ok || cur.w == nil || cur.w.Closed() || cur.user != user || epoch <= cur.epoch {
		return nil
	}
	return cur.w
}

func liveRegRemove(token [16]byte, w *ServerWorker) {
	liveRegMu.Lock()
	defer liveRegMu.Unlock()
	if cur, ok := liveReg[token]; ok && cur.w == w {
		delete(liveReg, token)
	}
}

// --- Client Lifecycle ---

func newResumableClientWorker(
	poolCtx context.Context,
	physCtx context.Context,
	physCancel context.CancelFunc,
	stream buf.Link,
	strategy ClientStrategy,
	policy ResumePolicy,
	tag string,
	open func(context.Context) (context.Context, *buf.Link, error),
	pool *Pool,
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
		pool:      pool,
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
	g.setOnCarrierError(func(expectedEpoch uint64) {
		if w.enterSuspendForEpoch(expectedEpoch) {
			w.startSupervisor()
		}
	})
	c.gate.Store(g)
	w.targetEpoch.Store(g.targetEpoch.Load())

	if err := sendResume(stream.Writer, token, 1, 0, 0); err != nil {
		c.cancel(err)
		return w
	}

	go c.runPhys(physCtx, c.rx.generation(), stream.Reader, nil, nil)
	go c.watchHalfOpen(policy.AckTimeout, nil, func() bool {
		w.halfOpenTriggered.Store(true)
		w.enterSuspend()
		w.startSupervisor()
		return false
	})
	go c.ackHeartbeat(nil, true)
	return w
}

func (m *ClientWorker) IsSuspended() bool {
	g := m.gate.Load()
	return g != nil && g.isSuspended()
}

const youngSessionThreshold = 2 * time.Second

func (m *ClientWorker) fastFailNonResumableSessions() int {
	now := time.Now()
	var drop []*Session
	m.Lock()
	for _, s := range m.sessions {
		if s.phase == outputOpen && (s.bulk.Load() || (!s.createdAt.IsZero() && now.Sub(s.createdAt) < youngSessionThreshold)) {
			drop = append(drop, s)
		}
	}
	m.Unlock()
	for _, s := range drop {
		s.close(true)
	}
	return len(drop)
}

func (m *ClientWorker) enterSuspend() {
	m.enterSuspendGuarded(0, false)
}

func (m *ClientWorker) enterSuspendForEpoch(expectedEpoch uint64) bool {
	return m.enterSuspendGuarded(expectedEpoch, true)
}

func (m *ClientWorker) enterSuspendGuarded(expectedEpoch uint64, checkEpoch bool) bool {
	m.suspMu.Lock()
	if checkEpoch {
		if g := m.gate.Load(); g != nil && g.targetEpoch.Load() != expectedEpoch {
			m.suspMu.Unlock()
			return false
		}
	}
	firstEntry := m.suspendEnd.IsZero()
	if firstEntry {
		timeout := m.resume.SuspendTimeout
		if timeout <= 0 {
			timeout = 10 * time.Second
		}
		m.suspendEnd = time.Now().Add(timeout)
	}
	m.rx.seal()
	changed := true
	if g := m.gate.Load(); g != nil {
		changed = g.setSuspended(true)
	}
	m.cancelPhys()
	m.interruptPhys()
	m.suspMu.Unlock()

	if firstEntry {
		if dropped := m.fastFailNonResumableSessions(); dropped > 0 {
			errors.LogInfo(context.Background(), "multiplex resume: fast-failed ", dropped, " young/bulk sessions on token ", tokenString(m.token))
		}
	}
	active := m.ActiveConnections()
	if firstEntry || changed {
		errors.LogInfo(context.Background(), "multiplex resume: suspend worker token ", tokenString(m.token), " sessions ", active)
	}
	if active == 0 {
		m.cancel(io.ErrClosedPipe)
		return false
	}
	return true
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
	if g != nil && !g.ackAndUnsuspend(expectedEpoch, peerRx) {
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
	if m.open == nil || m.Closed() || !m.supervising.CompareAndSwap(false, true) {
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
		for di := 0; ; di++ {
			if m.Closed() || !m.IsSuspended() {
				return
			}
			rem := time.Until(m.suspendDeadline())
			if rem <= 0 {
				m.cancel(io.ErrClosedPipe)
				return
			}
			if di > 0 || m.pool == nil || !m.pool.hasStandby() {
				dl := min(delays[di%len(delays)], rem)
				t := time.NewTimer(dl)
				select {
				case <-m.ctx.Done():
					t.Stop()
					return
				case <-t.C:
				}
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

	rem := time.Until(m.suspendDeadline())
	if rem <= 0 {
		return
	}
	wait := min(8*time.Second, rem)

	var (
		physCtx       context.Context
		attemptCancel context.CancelFunc
		physLink      *buf.Link
		err           error
		usedStandby   bool
	)
	if m.pool != nil {
		if sbCtx, sbCancel, sbLink, ok := m.pool.takeStandby(); ok {
			stopWatch := context.AfterFunc(m.ctx, func() {
				closeLink(sbCancel, sbLink)
			})
			physCtx, physLink, usedStandby = sbCtx, sbLink, true
			attemptCancel = func() {
				stopWatch()
				sbCancel()
			}
			m.pool.ensureStandby()
		}
	}
	if !usedStandby {
		physCtx, attemptCancel, physLink, err = dialWithTimeout(m.ctx, wait, m.open)
	}
	abortAttempt := func() {
		closeLink(attemptCancel, physLink)
	}
	if err != nil || m.Closed() || !m.IsSuspended() {
		abortAttempt()
		return
	}

	myEpoch := m.epoch.Add(1)
	m.rx.seal()
	snapRx, snapTip := m.rx.tipSnapshot()
	errors.LogInfo(context.Background(), "multiplex resume: redial token ", tokenString(m.token), " epoch ", myEpoch, " snapRx ", snapRx)
	traceLogRecv("redial", snapRx)

	if err := sendResume(physLink.Writer, m.token, myEpoch, snapRx, snapTip); err != nil {
		abortAttempt()
		if !usedStandby || m.Closed() || !m.IsSuspended() {
			return
		}
		rem = time.Until(m.suspendDeadline())
		if rem <= 0 {
			return
		}
		physCtx, attemptCancel, physLink, err = dialWithTimeout(m.ctx, min(8*time.Second, rem), m.open)
		if err != nil || m.Closed() || !m.IsSuspended() {
			abortAttempt()
			return
		}
		if err := sendResume(physLink.Writer, m.token, myEpoch, snapRx, snapTip); err != nil {
			abortAttempt()
			return
		}
	}

	m.suspMu.Lock()
	if g := m.gate.Load(); g != nil {
		ep, ok := g.swapTargetIfSuspended(physLink.Writer)
		if !ok {
			m.suspMu.Unlock()
			abortAttempt()
			return
		}
		m.targetEpoch.Store(ep)
	}
	gen := m.rx.newGeneration()
	m.replacePhys(*physLink, attemptCancel)
	m.suspMu.Unlock()
	if m.Closed() {
		abortAttempt()
		return
	}

	runDone := make(chan struct{})
	go m.carrier.runPhys(physCtx, gen, physLink.Reader, nil, runDone)

	rem = time.Until(m.suspendDeadline())
	if rem <= 0 {
		abortAttempt()
		return
	}
	timer := time.NewTimer(min(wait, rem))
	defer timer.Stop()
	select {
	case <-runDone:
	case <-m.ctx.Done():
		abortAttempt()
	case <-m.negReply:
		abortAttempt()
	case <-m.reboundCh:
	case <-timer.C:
		if m.IsSuspended() && m.rebindAcceptedEpoch.Load() != myEpoch {
			abortAttempt()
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
		return err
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
	if rp.HasHash {
		if err := checkDrift(context.Background(), g, tokenString(m.token), rp.RxCount, rp.Hash); err != nil {
			return err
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
	return m.carrier.handleStatusAck(meta, reader, tokenString(m.token))
}

// --- Server Lifecycle ---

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

func (w *ServerWorker) startResumeLoops() {
	go w.carrier.watchHalfOpen(4*time.Second, func() bool {
		return w.parkOnce.Load() || w.Closed()
	}, func() bool {
		w.parkForResume(context.Background())
		return true
	})
	go w.carrier.ackHeartbeat(func() bool {
		return w.parkOnce.Load()
	}, false)
}

func (w *ServerWorker) adoptEntry(ctx context.Context, rp ResumePayload, entry *suspendedWorker) error {
	if ch := entry.quiesced; ch != nil {
		select {
		case <-ch:
		case <-time.After(2 * time.Second):
		}
	}
	if rp.HasHash {
		if err := checkDrift(ctx, entry.gate, tokenString(rp.Token), rp.RxCount, rp.Hash); err != nil {
			closeParkedSessions(entry)
			return err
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
	if w.Closed() {
		w.Unlock()
		closeParkedSessions(entry)
		return io.ErrClosedPipe
	}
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
	if w.resumeHasToken && w.resumeToken != rp.Token {
		liveRegRemove(w.resumeToken, w)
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
		g.setOnCarrierError(func(expectedEpoch uint64) {
			if g.targetEpoch.Load() != expectedEpoch {
				return
			}
			if !w.parkForResume(context.Background()) {
				w.cancel(io.ErrClosedPipe)
			}
		})
		w.startResumeLoops()
	}

	replyRx, replyTip := w.rx.tipSnapshot()
	if err := sendResume(w.link.Writer, rp.Token, rp.Epoch, replyRx, replyTip); err != nil {
		return err
	}

	go func() {
		replayed := 0
		if g := w.gate.Load(); g != nil {
			sent := g.TxCount()
			if err := g.flushSinceEpoch(rp.RxCount, flushEpoch); err != nil {
				errors.LogInfoInner(context.Background(), err, "multiplex resume: rebind flush failed")
				if err != errStaleEpoch && !w.parkForResume(context.Background()) {
					w.cancel(err)
				}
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
		return err
	}
	rp, err := decodeResume(raw)
	if err != nil {
		return nonParkable(err)
	}

	validate := func(e *suspendedWorker) error {
		return validateRebind(e.tx, e.epoch, e.user, rp, w.localUser)
	}
	entry, found, err := hsAdopt(rp.Token, validate)
	if err != nil {
		return nonParkable(err)
	}
	if found {
		return w.adoptEntry(ctx, rp, entry)
	}

	if lw := liveStaleFor(rp.Token, rp.Epoch, w.localUser); lw != nil && lw != w {
		lw.parkForResume(ctx)
		entry, found, err := hsAdopt(rp.Token, validate)
		if err != nil {
			return nonParkable(err)
		}
		if found {
			errors.LogInfo(ctx, "multiplex resume: force-parked stale carrier for token ", tokenString(rp.Token), " epoch ", rp.Epoch)
			return w.adoptEntry(ctx, rp, entry)
		}
	}

	w.rsMu.Lock()
	if w.resumeHasToken && w.resumeToken != rp.Token {
		liveRegRemove(w.resumeToken, w)
	}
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
		g.setOnCarrierError(func(expectedEpoch uint64) {
			if g.targetEpoch.Load() != expectedEpoch {
				return
			}
			if !w.parkForResume(context.Background()) {
				w.cancel(io.ErrClosedPipe)
			}
		})
		w.gate.Store(g)
		w.startResumeLoops()
	}
	w.rsMu.Unlock()
	if g := w.gate.Load(); g != nil {
		g.SetLabel(tokenString(rp.Token))
	}

	negRx, negTip := w.rx.tipSnapshot()
	return sendResume(w.link.Writer, rp.Token, 0, negRx, negTip)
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
	return w.carrier.handleStatusAck(meta, reader, w.tokenString())
}
