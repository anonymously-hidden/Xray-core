package multiplex

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/log"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
)

type ServerWorker struct {
	*carrier
	dispatch func(context.Context, net.Destination, *buf.Link) error

	// Resume v2 state (zero-overhead when client is v1).
	localUser      string
	rsMu           sync.Mutex
	resumeToken    [16]byte
	resumeEpoch    uint64
	resumeHasToken bool
	resumeUser     string
	resumeDone     *tokenDone
	parkOnce       atomic.Bool
	quiesced       chan struct{}
}

func NewServerWorker(ctx context.Context, dispatch func(context.Context, net.Destination, *buf.Link) error, link *buf.Link) *ServerWorker {
	c := newCarrier(context.WithoutCancel(ctx), *link, 60*time.Second, false)
	w := &ServerWorker{
		carrier:   c,
		dispatch:  dispatch,
		localUser: boundIdentity(ctx),
		quiesced:  make(chan struct{}),
	}
	c.serverWorker = w
	go c.runPhys(ctx, 0, link.Reader, w.handleStatusNew, nil)
	return w
}

// boundIdentity extracts the authenticated VLESS user identity for this
// worker: email when set, else the account proto string. Empty only for
// anonymous inbounds.
func boundIdentity(ctx context.Context) string {
	ib := session.InboundFromContext(ctx)
	if ib == nil || ib.User == nil {
		return ""
	}
	if ib.User.Email != "" {
		return ib.User.Email
	}
	if ib.User.Account != nil {
		if s, ok := ib.User.Account.ToProto().(interface{ String() string }); ok {
			return s.String()
		}
	}
	return ""
}

// A non-nil dispatch return rejects admission; accepted backend failures use the link.
func (w *ServerWorker) dispatchFlow(ctx context.Context, dest net.Destination, flow *inboundFlow, output buf.Writer) {
	if err := w.dispatch(ctx, dest, &buf.Link{Reader: flow, Writer: output}); err != nil {
		if flow.GlobalID != [8]byte{} {
			XUDPManager.Lock()
			if XUDPManager.Map[flow.GlobalID] == flow {
				delete(XUDPManager.Map, flow.GlobalID)
			}
			XUDPManager.Unlock()
		}
		w.cancel(err)
		flow.Interrupt()
		flow.finish(true)
		errors.LogInfoInner(ctx, err, "failed to dispatch request to ", dest)
	}
}

func (w *ServerWorker) handleStatusNew(ctx context.Context, gen uint64, meta *FrameMetadata, reader *buf.BufferedReader) error {
	g := w.gate.Load()
	counted := g != nil && meta.GlobalID == [8]byte{} && meta.Target.Network == net.Network_TCP
	var mb buf.MultiBuffer
	var admittedSeq uint64
	if counted {
		if meta.Option.Has(OptionData) {
			var err error
			mb, err = readFullPayload(reader)
			if err != nil {
				return err
			}
		}
		var ok bool
		admittedSeq, ok = w.rx.admit(gen, true, meta.SessionID, mb)
		if !ok {
			buf.ReleaseMulti(mb)
			return nil
		}
	}

	w.RLock()
	previous := w.sessions[meta.SessionID]
	w.RUnlock()
	if previous != nil {
		previous.abort()
	}
	ctx = session.SubContextFromMuxInbound(ctx)
	if meta.Inbound != nil && meta.Inbound.Source.IsValid() && meta.Inbound.Local.IsValid() {
		if inbound := session.InboundFromContext(ctx); inbound != nil {
			newInbound := *inbound
			newInbound.Source = meta.Inbound.Source
			newInbound.Local = meta.Inbound.Local
			ctx = session.ContextWithInbound(ctx, &newInbound)
		}
	}
	errors.LogInfo(ctx, "received request for ", meta.Target)
	msg := &log.AccessMessage{
		To:     meta.Target,
		Status: log.AccessAccepted,
	}
	if inbound := session.InboundFromContext(ctx); inbound != nil && inbound.Source.IsValid() {
		msg.From = inbound.Source
		msg.Email = inbound.User.Email
	}
	ctx = log.ContextWithAccessMessage(ctx, msg)

	if network := session.AllowedNetworkFromContext(ctx); network != net.Network_Unknown && meta.Target.Network != network {
		buf.ReleaseMulti(mb)
		return errors.New("unexpected network ", meta.Target.Network)
	}

	if meta.GlobalID != [8]byte{} {
		return w.bindXUDP(ctx, meta, reader)
	}

	s := &Session{
		parent: w.carrier, phase: outputOpen,
		ID: meta.SessionID, target: net.Destination{Network: meta.Target.Network},
	}
	dispatchCtx := ctx
	if counted {
		dctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		s.setDetachCancel(cancel)
		s.setResumeWriter(g)
		dispatchCtx = dctx
	}
	s.flow = newInboundFlow(dispatchCtx, [8]byte{})
	s.flow.binding = s
	w.Lock()
	admitted := w.admitLocked(s)
	w.Unlock()
	if !admitted {
		s.flow.Interrupt()
		s.abort()
		buf.ReleaseMulti(mb)
		return errors.New("failed to add new session")
	}
	var output buf.Writer = s
	if meta.Target.Network == net.Network_UDP {
		output = &flowOutput{s.flow}
	}
	go w.dispatchFlow(dispatchCtx, meta.Target, s.flow, output)
	if counted {
		traceAdmit(s, admittedSeq, meta.SessionID, mb, "up")
		if !mb.IsEmpty() {
			if werr := s.writePayload(mb); werr != nil {
				s.Interrupt()
			}
		} else {
			buf.ReleaseMulti(mb)
		}
		w.maybeSendAck()
		return nil
	}
	if !meta.Option.Has(OptionData) {
		return nil
	}

	return copyFramePayload(reader, s, meta.Target)
}
