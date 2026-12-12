package multiplex

// VLESS multiplex session resume: carrier-independent logical session.
// Lock order: sendMu -> flushMu -> mu -> tx.mu / ackRecvMu.

import (
	"crypto/rand"
	"encoding/binary"
	goerrors "errors"
	"hash/crc32"
	"io"
	"sync"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
)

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
		MaxStreamBuffer: 256 * 1024,
		MaxWorkerBuffer: 4 * 1024 * 1024,
		AckEveryMs:      500,
		RedialDelays:    []time.Duration{500 * time.Millisecond, time.Second, 2 * time.Second},
		NoV2CacheTTL:    10 * time.Minute,
		AckTimeout:      4 * time.Second,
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

// tokenDone is a close-once token-scoped lifetime channel shared across rebinds.
type tokenDone struct {
	mu     sync.Mutex
	ch     chan struct{}
	closed bool
}

func newTokenDone() *tokenDone {
	return &tokenDone{ch: make(chan struct{})}
}

func (t *tokenDone) wait() <-chan struct{} {
	return t.ch
}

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

// rxState tracks the cumulative admitted frame count, seal state, reader
// generation, and rolling content hash tip.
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

func (r *rxState) Value() uint64 {
	return r.value()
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

// ResumePayload binds a new carrier to a suspended worker.
type ResumePayload struct {
	Token   [16]byte
	Epoch   uint64
	RxCount uint64
	Hash    uint64
	HasHash bool // wire presence only, never encoded
}

const (
	resumePayloadLen    = 16 + 8 + 8 + 8
	minResumePayloadLen = 16 + 8 + 8
)

// AckPayload reports the receiver's cumulative counted-frame count and content tip.
type AckPayload struct {
	RxCount uint64
	Hash    uint64
	HasHash bool // wire presence only, never encoded
}

const (
	ackPayloadLen    = 8 + 8
	minAckPayloadLen = 8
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

func writeControlFrame(writer buf.Writer, status SessionStatus, payload *buf.Buffer) error {
	meta := FrameMetadata{SessionStatus: status}
	meta.Option.Set(OptionData)
	return writeMetaWithFrame(writer, meta, buf.MultiBuffer{payload})
}

func readControlFrame(reader io.Reader) ([]byte, error) {
	b, err := readBlock(reader, buf.Size, "control frame too large: ")
	if err != nil {
		return nil, err
	}
	defer b.Release()
	raw := make([]byte, b.Len())
	copy(raw, b.Bytes())
	return raw, nil
}

// chainFP folds one counted frame's payload metadata into a cumulative hash.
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
