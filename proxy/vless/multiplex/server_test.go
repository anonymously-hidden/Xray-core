package multiplex_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/pipe"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/common/task"
	"github.com/xtls/xray-core/proxy/vless"
	"github.com/xtls/xray-core/proxy/vless/multiplex"
)

func newLinkPair() (*buf.Link, *buf.Link) {
	opt := pipe.WithoutSizeLimit()
	uplinkReader, uplinkWriter := pipe.New(opt)
	downlinkReader, downlinkWriter := pipe.New(opt)

	uplink := &buf.Link{
		Reader: uplinkReader,
		Writer: downlinkWriter,
	}

	downlink := &buf.Link{
		Reader: downlinkReader,
		Writer: uplinkWriter,
	}

	return uplink, downlink
}

func TestXTCPDispatchTarget(t *testing.T) {
	tag := t.Name()
	multiplex.RegisterXTCPPolicy(tag, multiplex.DefaultXTCPPolicy())
	defer multiplex.UnregisterXTCPPolicy(tag)

	serverLink, clientLink := newLinkPair()
	server := multiplex.NewServerWorker(t.Context(), func(_ context.Context, dest net.Destination, link *buf.Link) error {
		defer common.Close(link.Writer)
		return link.Writer.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte(dest.String()))})
	}, serverLink)
	defer server.Close()
	client := multiplex.NewClientWithTag(t.Context(), &vless.Multiplex{}, "", tag, func(ctx context.Context) (context.Context, *buf.Link, error) {
		return ctx, clientLink, nil
	})

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	target := net.TCPDestination(net.LocalHostIP, 443)
	ctx = session.ContextWithOutbound(ctx, &session.Outbound{
		Target:      target,
		RouteTarget: net.TCPDestination(net.DomainAddress("route.example"), 443),
	})
	input, writer := pipe.New()
	defer writer.Close()
	var reply buf.MultiBufferContainer
	defer reply.Close()
	if handled, err := client.Dispatch(ctx, &buf.Link{Reader: input, Writer: &reply}); !handled || err != nil {
		t.Fatalf("XTCP dispatch = (%t, %v)", handled, err)
	}
	if got := reply.String(); got != target.String() {
		t.Fatalf("XTCP server received %q, want %q", got, target)
	}
}

func TestRegressionOutboundLeak(t *testing.T) {
	originalOutbound := new(session.Outbound)
	serverCtx := session.ContextWithOutbound(context.Background(), originalOutbound)

	websiteUplink, websiteDownlink := newLinkPair()

	dispatch := func(ctx context.Context, dest net.Destination, link *buf.Link) error {
		// Emulate DefaultDispatcher's context mutation while forwarding real data.
		ob := session.OutboundFromContext(ctx)
		ob.Target = dest
		return task.Run(ctx,
			func() error { return buf.Copy(link.Reader, websiteDownlink.Writer) },
			func() error { return buf.Copy(websiteDownlink.Reader, link.Writer) })
	}

	multiplexServerUplink, multiplexServerDownlink := newLinkPair()
	multiplex.NewServerWorker(serverCtx, dispatch, multiplexServerUplink)

	client := multiplex.NewClientWorker(context.Background(), *multiplexServerDownlink, multiplex.ClientStrategy{})

	clientCtx := session.ContextWithOutbound(context.Background(), &session.Outbound{
		Target: net.TCPDestination(net.DomainAddress("www.example.com"), 80),
	})

	multiplexClientUplink, multiplexClientDownlink := newLinkPair()

	dispatched := make(chan error, 1)
	go func() {
		dispatched <- multiplex.Dispatch(clientCtx, multiplexClientUplink, func(ctx context.Context, s *multiplex.Session) error {
			if !client.TryAdmit(ctx, s) {
				return fmt.Errorf("unable to admit test child")
			}
			return nil
		})
	}()
	defer func() {
		client.Close()
		if err := <-dispatched; err != nil {
			t.Error("failed to dispatch: ", err)
		}
	}()

	{
		b := buf.FromBytes([]byte("hello"))
		common.Must(multiplexClientDownlink.Writer.WriteMultiBuffer(buf.MultiBuffer{b}))
	}

	resMb, err := websiteUplink.Reader.ReadMultiBuffer()
	common.Must(err)
	res := resMb.String()
	if res != "hello" {
		t.Error("upload: ", res)
	}

	{
		b := buf.FromBytes([]byte("world"))
		common.Must(websiteUplink.Writer.WriteMultiBuffer(buf.MultiBuffer{b}))
	}

	resMb, err = multiplexClientDownlink.Reader.ReadMultiBuffer()
	common.Must(err)
	res = resMb.String()
	if res != "world" {
		t.Error("download: ", res)
	}

	outbound := session.OutboundFromContext(serverCtx)
	if outbound != originalOutbound {
		t.Error("outbound got reassigned: ", outbound)
	}

	if outbound.Target.Address != nil {
		t.Error("outbound target got leaked: ", outbound.Target.String())
	}
}
