package mux

import (
	"context"
	goerrors "errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/common/signal/done"
	"github.com/xtls/xray-core/common/task"
	"github.com/xtls/xray-core/common/xudp"
	"github.com/xtls/xray-core/proxy"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/pipe"
)

type ClientManager struct {
	Enabled bool // whether mux is enabled from user config
	Picker  WorkerPicker
}

func (m *ClientManager) Dispatch(ctx context.Context, link *transport.Link) error {
	for i := 0; i < 16; i++ {
		worker, err := m.Picker.PickAvailable()
		if err != nil {
			return err
		}
		if worker.Dispatch(ctx, link) {
			return nil
		}
	}

	return errors.New("unable to find an available mux client")
}

type WorkerPicker interface {
	PickAvailable() (*ClientWorker, error)
}

type IncrementalWorkerPicker struct {
	Factory ClientWorkerFactory

	access      sync.Mutex
	workers     []*ClientWorker
	cleanupTask *task.Periodic
}

func (p *IncrementalWorkerPicker) cleanupFunc() error {
	p.access.Lock()
	defer p.access.Unlock()

	if len(p.workers) == 0 {
		return errors.New("no worker")
	}

	p.cleanup()
	return nil
}

func (p *IncrementalWorkerPicker) cleanup() {
	var activeWorkers []*ClientWorker
	for _, w := range p.workers {
		if !w.Closed() {
			activeWorkers = append(activeWorkers, w)
		}
	}
	p.workers = activeWorkers
}

func (p *IncrementalWorkerPicker) findAvailable() int {
	for idx, w := range p.workers {
		if !w.IsFull() && !w.IsSuspended() {
			return idx
		}
	}

	return -1
}

func (p *IncrementalWorkerPicker) pickInternal() (*ClientWorker, bool, error) {
	p.access.Lock()
	defer p.access.Unlock()

	idx := p.findAvailable()
	if idx >= 0 {
		n := len(p.workers)
		if n > 1 && idx != n-1 {
			p.workers[n-1], p.workers[idx] = p.workers[idx], p.workers[n-1]
		}
		return p.workers[idx], false, nil
	}

	p.cleanup()

	worker, err := p.Factory.Create()
	if err != nil {
		return nil, false, err
	}
	p.workers = append(p.workers, worker)

	if p.cleanupTask == nil {
		p.cleanupTask = &task.Periodic{
			Interval: time.Second * 30,
			Execute:  p.cleanupFunc,
		}
	}

	return worker, true, nil
}

func (p *IncrementalWorkerPicker) PickAvailable() (*ClientWorker, error) {
	worker, start, err := p.pickInternal()
	if start {
		common.Must(p.cleanupTask.Start())
	}

	return worker, err
}

type ClientWorkerFactory interface {
	Create() (*ClientWorker, error)
}

type DialingWorkerFactory struct {
	Proxy       proxy.Outbound
	Dialer      internet.Dialer
	Strategy    ClientStrategy
	Resume      ResumePolicy
	OutboundTag string
}

func (f *DialingWorkerFactory) Create() (*ClientWorker, error) {
	opts := []pipe.Option{pipe.WithSizeLimit(64 * 1024)}
	uplinkReader, upLinkWriter := pipe.New(opts...)
	downlinkReader, downlinkWriter := pipe.New(opts...)

	// Version negotiation is in-band on v1.mux.cool (RequestCommandMux on
	// every protocol, Vision flow preserved): a v2 worker announces its
	// resume token as the first frame, and the server sniffs it. Old
	// servers fail the unknown status fast with zero dials, which is also
	// the reliable fallback signal. A separate v2 magic hostname would go
	// out as plain TCP (Vision bypass) and leak the announce to whoever
	// answers that name on old servers.
	// Evaluate v2 ban BEFORE constructing the worker so a banned fallback
	// runs the pure v1 path (no gate, no Ack frames, no suspend/redial).
	banKey := v2BanKey(f.OutboundTag, muxCoolAddress)
	useV2 := f.Resume.Enabled && !isV2Banned(banKey)
	policy := f.Resume
	if !useV2 {
		policy = DisabledPolicy()
	}

	c, err := NewClientWorkerWithResume(transport.Link{
		Reader: downlinkReader,
		Writer: upLinkWriter,
	}, f.Strategy, policy)
	if err != nil {
		return nil, err
	}

	target := muxCoolAddress
	c.useV2 = useV2
	c.banKey = banKey
	c.redialP = f.Proxy
	c.redialD = f.Dialer
	c.redialAddr = target
	// The initial carrier dials through a probe: only a post-connect
	// instant death counts toward the v2 ban (see serveCarrier), and
	// connecting refreshes the half-open clock so slow initial dials get a
	// full AckTimeout window after the transport is actually up.
	probe := &banTrackingDialer{
		Dialer: f.Dialer,
		onConnect: func() {
			if c.gate != nil {
				c.gate.touchAckTime()
			}
		},
	}
	c.dialProbe = probe
	if c.gate != nil {
		c.gate.setOnCarrierError(func() {
			c.enterSuspend()
			c.startSupervisor(c.redialP, c.redialD, c.redialAddr)
		})
	}

	if useV2 {
		// Announce the resume token as the first frame so a later Resume
		// on a fresh carrier can rebind this worker's sessions server-side.
		// Uncounted: bypasses the gate, direct to the pipe.
		meta := FrameMetadata{SessionStatus: SessionStatusResume}
		meta.Option.Set(OptionData)
		payload := encodeResume(ResumePayload{Token: c.token, Epoch: c.epoch.Load(), RxCount: 0, Hash: 0, HasHash: true})
		if err := writeMetaWithFrame(upLinkWriter, meta, buf.MultiBuffer{payload}); err != nil {
			common.Must(c.Close())
			return nil, errors.New("failed to write resume announce").Base(err)
		}
	}

	go c.serveCarrier(f.Proxy, probe, uplinkReader, downlinkWriter, target, useV2)

	if useV2 {
		go c.watchHalfOpen(f.Proxy, f.Dialer, target)
		go c.ackHeartbeat()
	}

	return c, nil
}

type ClientStrategy struct {
	MaxConcurrency uint32
	MaxConnection  uint32
}

type ClientWorker struct {
	sessionManager *SessionManager
	link           transport.Link
	done           *done.Instance
	timer          *time.Ticker
	strategy       ClientStrategy
	resume         ResumePolicy
	token          [16]byte
	epoch          atomic.Uint64
	rx             rxState
	ackMu          ackState
	// Phase 2 suspend/resume state. gate is nil unless resume is enabled.
	gate        *carrierGate
	useV2       bool
	createdAt   time.Time
	supervising atomic.Bool
	redialP     proxy.Outbound
	redialD     internet.Dialer
	redialAddr  net.Address

	pipeMu     sync.Mutex
	downReader *buf.BufferedReader
	// downGen is the rx generation paired with downReader, stored
	// together under pipeMu: it is newGeneration()'s return value, the
	// single source for reader identity (a swap that installs a new
	// reader always retires the old generation with it).
	downGen  uint64
	downPipe buf.Reader
	upPipe   buf.Writer
	// targetEpoch records the gate's targetEpoch installed by the latest
	// attachCarrier/attachCarrierSwap, paired with downGen under pipeMu.
	targetEpoch uint64
	// rebindCh is broadcast (closed and replaced under pipeMu) whenever
	// attachCarrierSwap or clearSuspended updates carrier/suspend state,
	// waking waitRebind immediately instead of polling.
	rebindCh chan struct{}
	// carrierCancel cancels the currently active carrier's context when
	// superseded by a swap or when the worker closes.
	carrierCancel context.CancelFunc
	// banKey scopes the v2 fallback ban to this outbound tag + server.
	banKey string
	// suppressedEnds counts reactive Ends withheld for unknown sessions
	// while resume is active (see handleStatusKeep). Logged per event.
	suppressedEnds atomic.Uint64
	// sawResumeReply records any valid Resume reply (either epoch): a v2
	// server answers every announce immediately, so its absence at death
	// is the old-server evidence the fallback predicate needs. Frame
	// counters can't serve: the first payload is stored within ~100ms
	// while a real-path rejection is still traveling.
	sawResumeReply atomic.Bool
	// halfOpenTriggered records that watchHalfOpen unilaterally suspended
	// the carrier, so serveCarrier never misclassifies that self-initiated
	// cancel as an old v1 server rejection.
	halfOpenTriggered atomic.Bool
	// rebindAcceptedEpoch records the latest client epoch whose positive
	// Resume reply passed validation, preventing redialAttempt's attempt
	// timer from canceling an active replay flush.
	rebindAcceptedEpoch atomic.Uint64
	// negReply wakes redialAttempt when the server answers epoch 0
	// ("nothing parked yet"), so the supervisor retries on cadence.
	negReply chan struct{}
	// reboundCh wakes redialAttempt as soon as rebind completes so the
	// supervisor exits without stalling on the 8s attempt timeout.
	reboundCh chan struct{}
	// dialProbe records whether the initial carrier dial succeeded; only
	// post-connect deaths count toward the v2 ban (see serveCarrier).
	dialProbe  *banTrackingDialer
	suspMu     sync.Mutex
	suspendEnd time.Time
}

type ackState struct {
	mu       sync.Mutex
	lastSent uint64
	lastTime time.Time
	pending  bool
}

var (
	muxCoolAddress = net.DomainAddress("v1.mux.cool")
	muxCoolPort    = net.Port(9527)
)

// deliverDelay injects latency between admitting a client downlink frame
// and delivering it to the app (test-only hook, set via
// DeliverDelayForTest). Lets a kill land deterministically inside the
// admit/deliver window to prove mid-delivery cuts stay byte-exact.
// deliverInDelay counts frames currently inside the delay so the test
// can kill exactly while one is blocked (time-based kills race frame
// arrival and flake).
var deliverDelay atomic.Uint64 // nanoseconds

var deliverInDelay atomic.Int64

var deliverCycles atomic.Int64

// NewClientWorker creates a new mux.Client.
func NewClientWorker(stream transport.Link, s ClientStrategy) (*ClientWorker, error) {
	return NewClientWorkerWithResume(stream, s, DisabledPolicy())
}

// NewClientWorkerWithResume creates a mux client with opt-in resume policy.
// Flag-off (DisabledPolicy) follows the exact v1 path with zero extra cost.
func NewClientWorkerWithResume(stream transport.Link, s ClientStrategy, policy ResumePolicy) (*ClientWorker, error) {
	var token [16]byte
	if policy.Enabled {
		var err error
		token, err = NewToken()
		if err != nil {
			return nil, errors.New("failed to generate mux resume token").Base(err)
		}
	}
	c := &ClientWorker{
		sessionManager: NewSessionManager(),
		link:           stream,
		done:           done.New(),
		timer:          time.NewTicker(time.Second * 16),
		strategy:       s,
		resume:         policy,
		token:          token,
		createdAt:      time.Now(),
		rebindCh:       make(chan struct{}),
		negReply:       make(chan struct{}, 1),
		reboundCh:      make(chan struct{}, 1),
	}
	c.epoch.Store(uint64(time.Now().UnixNano()))
	if policy.Enabled {
		c.gate = newCarrierGate(stream.Writer, c.done.Wait(), policy)
		c.gate.SetLabel(c.tokenString())
		c.gate.dir = "up"
	}
	c.attachCarrier(stream.Writer, stream.Reader)

	go c.fetchOutput()
	go c.monitor()

	return c, nil
}

func (m *ClientWorker) TotalConnections() uint32 {
	return uint32(m.sessionManager.Count())
}

func (m *ClientWorker) ActiveConnections() uint32 {
	return uint32(m.sessionManager.Size())
}

// Closed returns true if this Client is closed.
func (m *ClientWorker) Closed() bool {
	return m.done.Done()
}

func (m *ClientWorker) WaitClosed() <-chan struct{} {
	return m.done.Wait()
}

func (m *ClientWorker) Close() error {
	return m.done.Close()
}

func (m *ClientWorker) monitor() {
	defer m.timer.Stop()

	for {
		checkSize := m.sessionManager.Size()
		checkCount := m.sessionManager.Count()
		select {
		case <-m.done.Wait():
			m.sessionManager.Close()
			m.cancelCarrier()
			m.interruptPipes()
			return
		case <-m.timer.C:
			if m.sessionManager.CloseIfNoSessionAndIdle(checkSize, checkCount) {
				common.Must(m.done.Close())
			}
		}
	}
}

func writeFirstPayload(reader buf.Reader, writer *Writer) error {
	err := buf.CopyOnceTimeout(reader, writer, time.Millisecond*100)
	if err == buf.ErrNotTimeoutReader || err == buf.ErrReadTimeout {
		return writer.WriteMultiBuffer(buf.MultiBuffer{})
	}

	if err != nil {
		return err
	}

	return nil
}

func fetchInput(ctx context.Context, s *Session, output buf.Writer) {
	outbounds := session.OutboundsFromContext(ctx)
	ob := outbounds[len(outbounds)-1]
	transferType := s.loadTransferType()
	var inbound *session.Inbound
	if session.IsReverseMuxFromContext(ctx) {
		inbound = session.InboundFromContext(ctx)
	}
	writer := NewWriter(s.ID, ob.Target, output, transferType, xudp.GetGlobalID(ctx), inbound)
	defer s.Close(false)
	defer writer.Close()

	errors.LogInfo(ctx, "dispatching request to ", ob.Target)
	if err := writeFirstPayload(s.input, writer); err != nil {
		errors.LogInfoInner(ctx, err, "failed to write first payload")
		writer.hasError = true
		return
	}

	if err := buf.Copy(s.input, writer); err != nil {
		errors.LogInfoInner(ctx, err, "failed to fetch all input")
		writer.hasError = true
		return
	}
}

func (m *ClientWorker) IsClosing() bool {
	sm := m.sessionManager
	if m.strategy.MaxConnection > 0 && sm.Count() >= int(m.strategy.MaxConnection) {
		return true
	}
	return false
}

// IsFull returns true if this ClientWorker is unable to accept more connections.
// it might be because it is closing, or the number of connections has reached the limit.
func (m *ClientWorker) IsFull() bool {
	if m.IsClosing() || m.Closed() {
		return true
	}

	sm := m.sessionManager
	if m.strategy.MaxConcurrency > 0 && sm.Size() >= int(m.strategy.MaxConcurrency) {
		return true
	}
	return false
}

func (m *ClientWorker) Dispatch(ctx context.Context, link *transport.Link) bool {
	if m.IsFull() || m.IsSuspended() {
		return false
	}

	sm := m.sessionManager
	s := sm.Allocate(&m.strategy, link.Reader, link.Writer)
	if s == nil {
		return false
	}
	// Compute the transfer type synchronously, before the session is
	// shared: fetchInput used to assign it on its own goroutine, racing
	// the reader loop's first NewReader.
	transferType := protocol.TransferTypeStream
	if outbounds := session.OutboundsFromContext(ctx); len(outbounds) > 0 {
		if ob := outbounds[len(outbounds)-1]; ob.Target.Network == net.Network_UDP {
			transferType = protocol.TransferTypePacket
		}
	}
	s.storeTransferType(transferType)
	go fetchInput(ctx, s, m.out())
	if _, ok := link.Reader.(*pipe.Reader); !ok {
		select {
		case <-ctx.Done():
		case <-s.done.Wait():
		}
	}
	return true
}

func (m *ClientWorker) handleStatueKeepAlive(meta *FrameMetadata, reader *buf.BufferedReader) error {
	if meta.Option.Has(OptionData) {
		return buf.Copy(NewStreamReader(reader), buf.Discard)
	}
	return nil
}

func (m *ClientWorker) handleStatusNew(gen uint64, meta *FrameMetadata, reader *buf.BufferedReader) error {
	if !m.resume.Enabled {
		// Flag-off: original upstream path (raw error fails fast).
		if meta.Option.Has(OptionData) {
			return buf.Copy(NewStreamReader(reader), buf.Discard)
		}
		return nil
	}
	if meta.Option.Has(OptionData) {
		if err := buf.Copy(NewStreamReader(reader), buf.Discard); err != nil {
			return &frameReadError{err}
		}
	}
	// New carries no rx slot on this side; the admit only honors the
	// seal and generation so a racing suspend still funnels the frame
	// into the replay path.
	m.rx.admit(gen, false, meta.SessionID, nil)
	return nil
}

func (m *ClientWorker) handleStatusKeep(gen uint64, meta *FrameMetadata, reader *buf.BufferedReader) error {
	if !meta.Option.Has(OptionData) {
		return nil
	}

	// Count only what was actually delivered: the sender counts at store
	// time, so a frame cut mid-payload must stay out of rx or the sender
	// will never replay it (silent loss). A downstream write error means
	// the carrier delivered fully — still count. Mirrors the server.
	// Admit-before-delivery: the frame is fully read, so counting now is
	// safe, and a seal (suspend snapshot) drops it for replay instead of
	// letting it slip past the snapshot and duplicate on rebind.
	count := m.resume.Enabled && meta.Target.Network != net.Network_UDP
	s, found := m.sessionManager.Get(meta.SessionID)
	if !found {
		// Resume-safe: do NOT answer an unknown Keep with an End.
		// A retained/counted End would replay on the next rebind and
		// close the peer session even when the miss was transient
		// (e.g. server parked the table a moment earlier). Discard +
		// count so the sender's replay accounting still advances.
		// Genuinely-unknown sessions now linger on the sender until the
		// app closes them; each suppression is counted and logged.
		if !m.resume.Enabled {
			// v1 parity: notify remote peer to close this session.
			// Routed via out() so it hits the live carrier after a
			// swap. Async: the gate may be suspended and must never
			// stall the reader loop.
			sid := meta.SessionID
			out := m.out()
			go func() {
				closingWriter := NewResponseWriter(sid, out, protocol.TransferTypeStream)
				closingWriter.Close()
			}()
		} else {
			n := m.suppressedEnds.Add(1)
			errors.LogInfo(context.Background(), "mux resume: suppressed reactive End for unknown session ", meta.SessionID, " total ", n)
		}

		// Read the payload for the content chain before discarding: the
		// sender chained it, so the tip must include it for later
		// verification, even though the session is unknown.
		mb, rerr := readFullFrame(NewStreamReader(reader))
		if rerr != nil {
			return &frameReadError{rerr}
		}
		if n, ok := m.rx.admit(gen, count, meta.SessionID, mb); ok {
			traceAdmit(nil, n, meta.SessionID, mb, "down")
			buf.ReleaseMulti(mb)
			m.maybeSendAck()
		} else {
			buf.ReleaseMulti(mb)
		}
		return nil
	}

	rr := s.NewReader(reader, &meta.Target)
	if !m.resume.Enabled {
		// Flag-off: original upstream streaming delivery — unbounded,
		// byte-identical v1 path.
		err := buf.Copy(rr, s.output)
		if err != nil && buf.IsWriteError(err) {
			errors.LogInfoInner(context.Background(), err, "failed to write to downstream. closing session ", s.ID)
			s.Close(false)
			return buf.Copy(rr, buf.Discard)
		}
		return err
	}
	mb, rerr := readFullFrame(rr)
	if rerr != nil {
		if rerr == errFrameTooLarge {
			return rerr
		}
		return &frameReadError{rerr}
	}
	// Sealed mid-suspend, or stale reader generation after a swap: drop
	// uncounted; the peer replays it after rebind. Delivering past the
	// snapshot would duplicate it.
	n, ok := m.rx.admit(gen, count, meta.SessionID, mb)
	if !ok {
		errors.LogInfo(context.Background(), "mux resume: dropped Keep while sealed sid ", meta.SessionID)
		buf.ReleaseMulti(mb)
		return nil
	}
	traceAdmit(s, n, meta.SessionID, mb, "down")
	if d := deliverDelay.Load(); d > 0 {
		deliverInDelay.Add(1)
		deliverCycles.Add(1)
		time.Sleep(time.Duration(d))
		deliverInDelay.Add(-1)
	}
	werr := s.output.WriteMultiBuffer(mb)
	m.maybeSendAck()
	if werr != nil {
		errors.LogInfoInner(context.Background(), werr, "failed to write to downstream. closing session ", s.ID)
		s.Close(false)
	}

	return nil
}

func (m *ClientWorker) handleStatusEnd(gen uint64, meta *FrameMetadata, reader *buf.BufferedReader) error {
	if !m.resume.Enabled {
		// Flag-off: original upstream close-first path.
		if s, found := m.sessionManager.Get(meta.SessionID); found {
			s.Close(false)
		}
		if meta.Option.Has(OptionData) {
			if err := buf.Copy(NewStreamReader(reader), buf.Discard); err != nil {
				return &frameReadError{err}
			}
		}
		return nil
	}
	// Resume path: consume the frame, then admit. A sealed End (or a
	// stale generation) belongs to a suspend in progress: leave it
	// uncounted (and the session open) so the rebind replays it.
	if meta.Option.Has(OptionData) {
		if err := buf.Copy(NewStreamReader(reader), buf.Discard); err != nil {
			return &frameReadError{err}
		}
	}
	n, ok := m.rx.admit(gen, true, meta.SessionID, nil)
	if !ok {
		errors.LogInfo(context.Background(), "mux resume: dropped End while sealed sid ", meta.SessionID)
		return nil
	}
	if s, found := m.sessionManager.Get(meta.SessionID); found {
		traceAdmit(s, n, meta.SessionID, nil, "down")
		s.Close(false)
	} else {
		traceAdmit(nil, n, meta.SessionID, nil, "down")
	}
	m.maybeSendAck()
	return nil
}

// handleStatusResume processes the server Resume reply on a reattached
// carrier: validate, replay retained frames past the server's rx, resume.
func (m *ClientWorker) handleStatusResume(meta *FrameMetadata, reader *buf.BufferedReader) error {
	if !m.resume.Enabled {
		return errors.New("unexpected resume status")
	}
	if !meta.Option.Has(OptionData) {
		return nil
	}
	raw, err := readControlFrame(reader)
	if err != nil {
		if err == errFrameTooLarge {
			return err
		}
		return &frameReadError{err}
	}
	if len(raw) < minResumePayloadLen {
		return errors.New("short resume payload")
	}
	rp, err := decodeResume(raw)
	if err != nil {
		return err
	}
	if rp.Token != m.token {
		return errors.New("resume token mismatch")
	}
	prevSaw := m.sawResumeReply.Swap(true)
	// Any valid Resume reply proves v2 on this tag: clear the fallback
	// streak (a negative epoch-0 reply counts too — only v2 speaks it).
	clearV2Fails(m.banKey)
	curEpoch := m.epoch.Load()
	if rp.Epoch == 0 {
		// If the initial carrier never reached the server (no prior Resume
		// reply, rx==0, and every client frame from seq 1 is still retained),
		// the server just created a fresh ServerWorker for this token: accept
		// it and replay from 0 instead of spinning in a negReply loop.
		if !prevSaw && m.IsSuspended() && rp.RxCount == 0 && m.rx.Value() == 0 && (m.gate == nil || m.gate.ackedCount() == 0) {
			rp.Epoch = curEpoch
		} else {
			// Negative reply: the server has nothing parked (fresh carrier
			// raced a park, or a previous park expired). Stay suspended and
			// keep redialing on cadence; do NOT resume, flush, or clear.
			select {
			case m.negReply <- struct{}{}:
			default:
			}
			return nil
		}
	}
	// Stale or mismatched epoch reply: only the active attempt's exact epoch
	// may trigger a replay flush. Also ignore duplicate replies once already
	// unsuspended (or already accepted for this epoch).
	if rp.Epoch != curEpoch || !m.IsSuspended() {
		return nil
	}
	if m.gate != nil && rp.RxCount > m.gate.TxCount() {
		return errors.New("resume count beyond sent")
	}
	// Fail closed on content drift: the server's (rx, hash) tip must
	// match our sent history. Returning a plain error tears the worker
	// down via the read loop (fail closed, today's behavior).
	if rp.HasHash {
		if g := m.gate; g != nil {
			if ok, drift, local := g.verifyRxHash(rp.RxCount, rp.Hash); drift {
				errors.LogWarning(context.Background(), "mux resume: RESUME DRIFT token ", m.tokenString(), " rx ", rp.RxCount, " peer ", rp.Hash, " local ", local)
				return errors.New("resume content drift")
			} else if !ok {
				errors.LogInfo(context.Background(), "mux resume: hash outside retained window, skipping drift check")
			}
		}
	}
	if m.rebindAcceptedEpoch.Swap(curEpoch) == curEpoch {
		return nil
	}
	flushEpoch := m.currentTargetEpoch()
	flushed := 0
	go func() {
		if m.gate != nil {
			sent := m.gate.TxCount()
			if err := m.gate.flushSinceEpoch(rp.RxCount, flushEpoch); err != nil {
				errors.LogInfoInner(context.Background(), err, "mux resume: rebind flush failed")
				return
			}
			// Free what the peer confirms and unsuspend atomically only if
			// our target epoch is still active.
			if !m.clearSuspendedForEpoch(flushEpoch, rp.RxCount) {
				errors.LogInfo(context.Background(), "mux resume: stale rebind flush skipped unsuspend token ", m.tokenString())
				return
			}
			if sent > rp.RxCount {
				flushed = int(sent - rp.RxCount)
			}
		} else {
			m.clearSuspended()
		}
		errors.LogInfo(context.Background(), "mux resume: reattached token ", m.tokenString(), " replayed ", flushed, " frames")
	}()
	// Flush runs off the reader loop (bidirectional unacked data above
	// the pipe buffers would deadlock two inline flushes). The carrier
	// stays readable meanwhile.
	return nil
}

// handleStatusAck frees retained frames up to the peer's rx count.
func (m *ClientWorker) handleStatusAck(meta *FrameMetadata, reader *buf.BufferedReader) error {
	if !m.resume.Enabled {
		return errors.New("unexpected ack status")
	}
	if !meta.Option.Has(OptionData) {
		return nil
	}
	raw, err := readControlFrame(reader)
	if err != nil {
		if err == errFrameTooLarge {
			return err
		}
		return &frameReadError{err}
	}
	if len(raw) < minAckPayloadLen {
		return errors.New("short ack payload")
	}
	ap, err := decodeAck(raw)
	if err != nil {
		return err
	}
	if g := m.gate; g != nil {
		if ap.RxCount > g.TxCount() {
			errors.LogWarning(context.Background(), "mux resume: ack count beyond sent token ", m.tokenString(), " rx ", ap.RxCount, " tx ", g.TxCount())
			return errors.New("ack count beyond sent")
		}
		g.ack(ap.RxCount)
		if ap.HasHash {
			if ok, drift, local := g.verifyRxHash(ap.RxCount, ap.Hash); drift {
				errors.LogWarning(context.Background(), "mux resume: RESUME DRIFT token ", m.tokenString(), " rx ", ap.RxCount, " peer ", ap.Hash, " local ", local)
				return errors.New("resume content drift")
			} else if !ok {
				errors.LogInfo(context.Background(), "mux resume: hash outside retained window, skipping drift check")
			}
		}
	}
	return nil
}

// maybeSendAck emits Ack{rxCount, tip} at most every AckEveryMs when rx advanced.
// A trailing ack is scheduled when rate-limited with unacked rx, so a
// burst's last frame is never left unacked (see server maybeSendAck).
// Count and tip come from one atomic snapshot so the sender never
// verifies a count against a tip that has already moved past it.
func (m *ClientWorker) maybeSendAck() {
	if !m.resume.Enabled || m.gate == nil {
		return
	}
	intervalMs := m.resume.AckEveryMs
	if intervalMs <= 0 {
		intervalMs = 500
	}
	interval := time.Duration(intervalMs) * time.Millisecond
	now := time.Now()
	m.ackMu.mu.Lock()
	count, tip := m.rx.tipSnapshot()
	advanced := count != m.ackMu.lastSent
	// Frame-count trigger: bulk traffic must not wait out the whole
	// timer per window (see server maybeSendAck).
	if advanced && (count-m.ackMu.lastSent >= 8 || now.Sub(m.ackMu.lastTime) >= interval) {
		m.ackMu.lastSent = count
		m.ackMu.lastTime = now
		m.ackMu.mu.Unlock()
		m.gate.writeAck(count, tip)
		return
	}
	if advanced && !m.ackMu.pending {
		m.ackMu.pending = true
		wait := interval - now.Sub(m.ackMu.lastTime)
		m.ackMu.mu.Unlock()
		time.AfterFunc(wait, m.sendTrailingAck)
		return
	}
	m.ackMu.mu.Unlock()
}

// sendTrailingAck emits the delayed ack scheduled by maybeSendAck.
func (m *ClientWorker) sendTrailingAck() {
	m.ackMu.mu.Lock()
	m.ackMu.pending = false
	count, tip := m.rx.tipSnapshot()
	if count == m.ackMu.lastSent {
		m.ackMu.mu.Unlock()
		return
	}
	m.ackMu.lastSent = count
	m.ackMu.lastTime = time.Now()
	m.ackMu.mu.Unlock()
	if m.gate != nil {
		m.gate.writeAck(count, tip)
	}
}

// currentDownReaderGen returns the live downlink reader together with its
// rx generation, atomically: a swap between separate calls could hand
// fetchOutput a reader that no longer matches the generation it compares.
func (m *ClientWorker) currentDownReaderGen() (*buf.BufferedReader, uint64) {
	m.pipeMu.Lock()
	defer m.pipeMu.Unlock()
	return m.downReader, m.downGen
}

func (m *ClientWorker) fetchOutput() {
	defer func() {
		common.Must(m.done.Close())
	}()

	for {
		reader, gen := m.currentDownReaderGen()
		if m.readLoop(reader, gen) {
			return
		}
		// Carrier read failed. v1 path (or closed worker): fail fast.
		if m.gate == nil || m.done.Done() {
			return
		}
		// A swap landed while reading: the new downlink (and its Resume
		// reply) is already installed — read it immediately instead of
		// waiting out a poll with a stale generation baseline.
		if m.currentGen() != gen {
			continue
		}
		// Suspended: park until rebind swaps in a fresh reader, the
		// worker closes, or the episode times out.
		if !m.waitRebind(gen) {
			return
		}
	}
}

// frameReadError marks bytes that never arrived: the carrier died
// mid-frame. Unlike decode/protocol errors (corrupt data on a live
// carrier — fail fast), these must park and wait: the downlink can error
// before suspension is recorded, and only a rebind clears it.
type frameReadError struct{ err error }

func (e *frameReadError) Error() string { return e.err.Error() }
func (e *frameReadError) Unwrap() error { return e.err }

// currentGen returns the live rx generation (the newest installed
// downlink's). Called wherever fetchOutput compares against the
// generation it read earlier.
func (m *ClientWorker) currentGen() uint64 {
	m.pipeMu.Lock()
	defer m.pipeMu.Unlock()
	return m.downGen
}

// readLoop processes frames until the carrier errors. True = worker done.
// gen is the rx generation this reader belongs to: if a swap landed
// (stale reader with buffered leftovers), stop at once so fetchOutput
// switches to the new reader instead of parsing dead bytes the new
// generation must replay.
func (m *ClientWorker) readLoop(reader *buf.BufferedReader, gen uint64) bool {
	var meta FrameMetadata
	for {
		if m.currentGen() != gen {
			return false
		}
		err := meta.Unmarshal(reader, false)
		if err != nil {
			if errors.Cause(err) != io.EOF {
				errors.LogInfoInner(context.Background(), err, "failed to read metadata")
			}
			return false
		}

		switch meta.SessionStatus {
		case SessionStatusKeepAlive:
			err = m.handleStatueKeepAlive(&meta, reader)
		case SessionStatusEnd:
			err = m.handleStatusEnd(gen, &meta, reader)
		case SessionStatusNew:
			err = m.handleStatusNew(gen, &meta, reader)
		case SessionStatusKeep:
			err = m.handleStatusKeep(gen, &meta, reader)
		case SessionStatusResume:
			err = m.handleStatusResume(&meta, reader)
		case SessionStatusAck:
			err = m.handleStatusAck(&meta, reader)
		default:
			status := meta.SessionStatus
			errors.LogError(context.Background(), "unknown status: ", status)
			return true
		}

		if err != nil {
			// Transport loss parks even before suspension is recorded
			// (the downlink can error first); decode and protocol
			// errors still fail fast.
			var fre *frameReadError
			if goerrors.As(err, &fre) {
				return false
			}
			errors.LogInfoInner(context.Background(), err, "failed to process data")
			return true
		}
	}
}

// waitRebind parks fetchOutput until a rebind swaps the reader, the worker
// closes, or the suspend episode times out. False = give up. gen is the
// rx generation the caller just read: a swap between the caller's check
// and this capture would otherwise miss one reply and cost that attempt.
// The generation check is the point: attachCarrierSwap retires the old
// generation on every rebind, so fetchOutput picks up the new downlink
// and reads the server's Resume reply (which clears the suspend). Waiting
// on !IsSuspended alone would deadlock, since only the reply reader can
// clear it.
func (m *ClientWorker) waitRebind(gen uint64) bool {
	for {
		if m.done.Done() {
			return false
		}
		m.pipeMu.Lock()
		curGen := m.downGen
		ch := m.rebindCh
		m.pipeMu.Unlock()
		if !m.IsSuspended() || curGen != gen {
			return true
		}
		rem := time.Until(m.suspendDeadline())
		if rem <= 0 {
			return false
		}
		if rem > 500*time.Millisecond {
			rem = 500 * time.Millisecond
		}
		t := time.NewTimer(rem)
		select {
		case <-m.done.Wait():
			t.Stop()
			return false
		case <-ch:
			t.Stop()
		case <-t.C:
		}
	}
}
