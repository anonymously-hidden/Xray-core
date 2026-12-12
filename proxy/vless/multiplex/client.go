package multiplex

import (
	"context"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/proxy"
	"github.com/xtls/xray-core/proxy/vless"
)

// Client owns the logical stream pools.
type Client struct {
	config *vless.Multiplex
	tcp    *Pool
	udp    *Pool
	xtcp   *xtcpClient
}

func NewClient(ctx context.Context, config *vless.Multiplex, network string, open func(context.Context) (context.Context, *buf.Link, error)) *Client {
	return NewClientWithTag(ctx, config, network, "", open)
}

func NewClientWithTag(ctx context.Context, config *vless.Multiplex, network string, tag string, open func(context.Context) (context.Context, *buf.Link, error)) *Client {
	c := &Client{config: config}
	policy := LookupResumePolicy(tag)
	pool := func(maxInnerConns, maxReuseTimes int32, resume ResumePolicy, resumeTag string) *Pool {
		if network == "xdrive" {
			maxInnerConns = max(maxInnerConns, 128)
			maxReuseTimes = 65535
		}
		return NewPoolWithResume(ctx, ClientStrategy{MaxInnerConns: uint32(maxInnerConns), MaxReuseTimes: uint32(maxReuseTimes)}, resume, resumeTag, open)
	}
	if config.MaxInnerConns > 0 || network == "xdrive" {
		c.tcp = pool(config.MaxInnerConns, config.MaxReuseTimes, policy, tag)
	}
	if xtcpPolicy := LookupXTCPPolicy(tag); xtcpPolicy.Enabled {
		c.xtcp = newXTCPClient(ctx, xtcpPolicy, policy, tag, open)
	}
	if config.XudpMaxInnerConns > 0 {
		c.udp = pool(config.XudpMaxInnerConns, config.XudpMaxReuseTimes, DisabledPolicy(), "")
	}
	return c
}

func (c *Client) Dispatch(ctx context.Context, link *buf.Link) (bool, error) {
	if c == nil {
		return false, nil
	}
	pool := c.tcp
	outbounds := session.OutboundsFromContext(ctx)
	target := outbounds[len(outbounds)-1].Target
	if target.Network == net.Network_TCP && c.xtcp != nil {
		return true, c.xtcp.Dispatch(ctx, link)
	}
	if target.Network == net.Network_UDP && c.udp != nil {
		pool = c.udp
	}
	if pool == nil {
		return false, nil
	}
	if target.Network == net.Network_UDP && target.Port == 443 {
		switch c.config.GetXudpProxyUDP443() {
		case "reject", "":
			proxy.DropUDP(ctx, link.Reader)
			return true, errors.New("XUDP rejected UDP/443 traffic")
		case "skip":
			return false, nil
		}
	}
	return true, Dispatch(ctx, link, pool.Admit)
}

type deferredWriterClose struct{}

func (deferredWriterClose) Error() string          { return "defer link writer close" }
func (deferredWriterClose) DeferWriterClose() bool { return true }

// Dispatch runs a logical child. The caller owns the application endpoints.
func Dispatch(ctx context.Context, link *buf.Link, admit func(context.Context, *Session) error, finish ...func(context.Context)) error {
	s := NewSession(ctx, link)
	if err := admit(ctx, s); err != nil {
		return err
	}
	go fetchInput(ctx, s)
	callerDone := ctx.Done()
	if session.TimeoutOnlyFromContext(ctx) {
		callerDone = nil
	}
	select {
	case <-callerDone:
		s.Close()
	case <-s.WaitClosed():
	}
	// The session is sealed. Only a response write already in progress can
	// still hold the application writer.
	writingResponse := s.writingResponse.Load()
	if len(finish) != 0 {
		if writingResponse {
			go finish[0](s.parent.ctx)
		} else {
			finish[0](s.parent.ctx)
		}
	} else if writingResponse {
		return deferredWriterClose{}
	}
	return nil
}

// Pool serializes unpublished opening with cancelable admission.
type Pool struct {
	ctx      context.Context
	access   sync.Mutex
	opening  chan struct{}
	workers  []*ClientWorker
	strategy ClientStrategy
	resume   ResumePolicy
	tag      string
	open     func(context.Context) (context.Context, *buf.Link, error)

	standby        *standbyLink
	standbyDialing bool
}

type standbyLink struct {
	ctx    context.Context
	cancel context.CancelFunc
	link   *buf.Link
	timer  *time.Timer
}

const standbyTTL = 30 * time.Second

// NewPool borrows ctx; open must return a context derived from its input context.
func NewPool(ctx context.Context, strategy ClientStrategy, open func(context.Context) (context.Context, *buf.Link, error)) *Pool {
	return NewPoolWithResume(ctx, strategy, DisabledPolicy(), "", open)
}

func NewPoolWithResume(ctx context.Context, strategy ClientStrategy, resume ResumePolicy, tag string, open func(context.Context) (context.Context, *buf.Link, error)) *Pool {
	return &Pool{ctx: ctx, strategy: strategy, resume: resume, tag: tag, open: open}
}

func (p *Pool) Admit(ctx context.Context, s *Session) error {
	p.access.Lock()
	for {
		if err := ctx.Err(); err != nil {
			p.access.Unlock()
			return err
		}
		if p.ctx.Err() != nil {
			p.access.Unlock()
			return io.ErrClosedPipe
		}
		for _, worker := range p.workers {
			if worker.TryAdmit(ctx, s) {
				p.access.Unlock()
				return nil
			}
		}
		if p.opening == nil {
			p.opening = make(chan struct{})
			break
		}
		wait := p.opening
		p.access.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-p.ctx.Done():
			return io.ErrClosedPipe
		case <-wait:
		}
		p.access.Lock()
	}
	p.access.Unlock()
	opening, cancel := context.WithCancel(p.ctx)
	stopCaller := context.AfterFunc(ctx, cancel)
	physicalCtx, physicalLink, err := p.open(opening)
	if !stopCaller() && err == nil {
		err = context.Canceled
	}
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	if p.ctx.Err() != nil {
		err = io.ErrClosedPipe
	}
	p.access.Lock()
	close(p.opening)
	p.opening = nil
	var worker *ClientWorker
	useV2 := false
	if err == nil {
		useV2 = p.resume.Enabled && !isV2Banned(p.tag)
		if useV2 {
			worker = newResumableClientWorker(p.ctx, physicalCtx, cancel, *physicalLink, p.strategy, p.resume, p.tag, p.open, p)
		} else {
			worker = NewClientWorker(physicalCtx, *physicalLink, p.strategy)
		}
		if !worker.TryAdmit(ctx, s) {
			err = ctx.Err()
			if err == nil {
				err = errors.New("unable to admit multiplex child")
			}
		} else {
			p.workers = append(p.workers, worker)
		}
	}
	p.access.Unlock()
	if err == nil && useV2 {
		p.ensureStandby()
	}
	if err != nil {
		if worker != nil {
			worker.Close()
		}
		cancel()
		if physicalLink != nil {
			common.Interrupt(physicalLink.Reader)
			common.Interrupt(physicalLink.Writer)
		}
		return err
	}
	context.AfterFunc(worker.ctx, func() {
		if !useV2 {
			cancel()
		}
		var stale *standbyLink
		p.access.Lock()
		p.workers = slices.DeleteFunc(p.workers, func(current *ClientWorker) bool { return current == worker })
		if len(p.workers) == 0 {
			stale = p.standby
			p.standby = nil
		}
		p.access.Unlock()
		closeStandby(stale)
	})
	return nil
}

func closeLink(cancel context.CancelFunc, link *buf.Link) {
	if cancel != nil {
		cancel()
	}
	if link != nil {
		common.Interrupt(link.Reader)
		common.Interrupt(link.Writer)
	}
}

func dialWithTimeout(parent context.Context, timeout time.Duration, open func(context.Context) (context.Context, *buf.Link, error)) (context.Context, context.CancelFunc, *buf.Link, error) {
	dialCtx, cancel := context.WithCancel(parent)
	timer := time.AfterFunc(timeout, cancel)
	physCtx, physLink, err := open(dialCtx)
	if !timer.Stop() && err == nil {
		err = context.DeadlineExceeded
	}
	return physCtx, cancel, physLink, err
}

func closeStandby(sb *standbyLink) {
	if sb == nil {
		return
	}
	if sb.timer != nil {
		sb.timer.Stop()
	}
	closeLink(sb.cancel, sb.link)
}

func (p *Pool) hasStandby() bool {
	p.access.Lock()
	ok := p.standby != nil && p.standby.ctx.Err() == nil
	p.access.Unlock()
	return ok
}

func (p *Pool) takeStandby() (context.Context, context.CancelFunc, *buf.Link, bool) {
	p.access.Lock()
	sb := p.standby
	p.standby = nil
	p.access.Unlock()
	if sb == nil {
		return nil, nil, nil, false
	}
	if sb.timer != nil {
		sb.timer.Stop()
	}
	if sb.ctx.Err() != nil {
		closeStandby(sb)
		return nil, nil, nil, false
	}
	return sb.ctx, sb.cancel, sb.link, true
}

func (p *Pool) ensureStandby() {
	if p == nil || !p.resume.Enabled || isV2Banned(p.tag) || p.open == nil || p.ctx.Err() != nil {
		return
	}
	p.access.Lock()
	if p.standbyDialing || (p.standby != nil && p.standby.ctx.Err() == nil) || len(p.workers) == 0 {
		p.access.Unlock()
		return
	}
	stale := p.standby
	p.standby = nil
	p.standbyDialing = true
	p.access.Unlock()
	closeStandby(stale)

	go func() {
		physCtx, sbCancel, physLink, err := dialWithTimeout(p.ctx, 8*time.Second, p.open)
		if err != nil || physLink == nil || p.ctx.Err() != nil {
			closeLink(sbCancel, physLink)
			p.access.Lock()
			p.standbyDialing = false
			p.access.Unlock()
			return
		}
		sb := &standbyLink{ctx: physCtx, cancel: sbCancel, link: physLink}
		p.access.Lock()
		p.standbyDialing = false
		if p.ctx.Err() != nil || len(p.workers) == 0 || p.standby != nil {
			p.access.Unlock()
			closeStandby(sb)
			return
		}
		sb.timer = time.AfterFunc(standbyTTL, func() {
			p.access.Lock()
			if p.standby == sb {
				p.standby = nil
				p.access.Unlock()
				closeStandby(sb)
				return
			}
			p.access.Unlock()
		})
		p.standby = sb
		p.access.Unlock()
	}()
}

type ClientStrategy struct {
	MaxInnerConns uint32
	MaxReuseTimes uint32
}

type ClientWorker struct {
	*carrier
	strategy ClientStrategy

	resume              ResumePolicy
	tag                 string
	pool                *Pool
	open                func(context.Context) (context.Context, *buf.Link, error)
	token               [16]byte
	epoch               atomic.Uint64
	targetEpoch         atomic.Uint64
	rebindAcceptedEpoch atomic.Uint64
	createdAt           time.Time
	sawResumeReply      atomic.Bool
	halfOpenTriggered   atomic.Bool
	supervising         atomic.Bool
	suspMu              sync.Mutex
	suspendEnd          time.Time
	negReply            chan struct{}
	reboundCh           chan struct{}
}

func NewClientWorker(ctx context.Context, stream buf.Link, strategy ClientStrategy) *ClientWorker {
	c := &ClientWorker{carrier: newCarrier(ctx, stream, 16*time.Second, true), strategy: strategy}
	go c.runPhys(context.Background(), 0, stream.Reader, nil, nil)
	return c
}

func (c *ClientWorker) TotalConnections() uint32 {
	c.RLock()
	defer c.RUnlock()
	return uint32(c.count)
}

func writeFirstPayload(s *Session) error {
	err := buf.CopyOnceTimeout(s.input, s, time.Millisecond*100)
	if err == buf.ErrNotTimeoutReader || err == buf.ErrReadTimeout {
		return s.WriteMultiBuffer(nil)
	}
	return err
}

func fetchInput(ctx context.Context, s *Session) {
	var err error
	defer func() { s.CloseWithError(err) }()
	errors.LogInfo(ctx, "dispatching request to ", s.target)
	if err = writeFirstPayload(s); err != nil {
		errors.LogInfoInner(ctx, err, "failed to write first payload")
		return
	}
	if err = buf.Copy(s.input, s); err != nil {
		errors.LogInfoInner(ctx, err, "failed to fetch all input")
	}
}

// TryAdmit publishes this prepared child without input or foreign cleanup.
func (m *ClientWorker) TryAdmit(ctx context.Context, s *Session) bool {
	if m.IsSuspended() {
		return false
	}
	m.Lock()
	defer m.Unlock()
	if ctx.Err() != nil || m.Closed() || m.IsSuspended() || m.count == 65535 ||
		(m.strategy.MaxInnerConns > 0 && m.active >= int(m.strategy.MaxInnerConns)) ||
		(m.strategy.MaxReuseTimes > 0 && uint32(m.count) >= m.strategy.MaxReuseTimes) {
		return false
	}
	s.parent, s.ID, s.phase, s.done = m.carrier, m.count+1, outputOpen, make(chan struct{})
	if g := m.gate.Load(); g != nil {
		s.setResumeWriter(g)
	}
	return m.admitLocked(s)
}
