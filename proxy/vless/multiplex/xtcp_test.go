package multiplex_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/bitmask"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/pipe"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/proxy/vless"
	"github.com/xtls/xray-core/proxy/vless/multiplex"
)

func roundTripXTCPMeta(t *testing.T, in multiplex.FrameMetadata, udp *net.Destination) multiplex.FrameMetadata {
	t.Helper()
	wire := buf.New()
	defer wire.Release()
	wire.UDP = udp
	if err := in.WriteTo(wire); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	var out multiplex.FrameMetadata
	if err := out.Unmarshal(bytes.NewReader(wire.Bytes()), false); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	return out
}

func TestXTCPFrameRoundTrip(t *testing.T) {
	tcpTarget := net.TCPDestination(net.DomainAddress("xtcp.example.test"), 443)
	udpTarget := net.UDPDestination(net.ParseAddress("8.8.8.8"), 53)

	t.Run("New_OptionSeq", func(t *testing.T) {
		gid := [8]byte{0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88}
		in := multiplex.FrameMetadata{
			Target: tcpTarget, SessionID: 1, SessionStatus: multiplex.SessionStatusNew,
			Option: multiplex.OptionData | multiplex.OptionSeq, GlobalID: gid, Seq: 0,
		}
		out := roundTripXTCPMeta(t, in, nil)
		if out != in {
			t.Fatalf("got %+v, want %+v", out, in)
		}
	})

	t.Run("Keep_OptionSeq_OptionBulk_GlobalID0x02_NotMisparsedAsXUDP", func(t *testing.T) {
		// GlobalID[0] == 0x02 == byte(TargetNetworkUDP); must NOT be misparsed as XUDP Keep.
		gid := [8]byte{0x02, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x01}
		in := multiplex.FrameMetadata{
			SessionID: 42, SessionStatus: multiplex.SessionStatusKeep,
			Option: multiplex.OptionData | multiplex.OptionSeq | multiplex.OptionBulk, GlobalID: gid, Seq: 123456789,
		}
		out := roundTripXTCPMeta(t, in, nil)
		if out.Target.Network != net.Network_Unknown || out.GlobalID != gid || out.Seq != in.Seq ||
			!out.Option.Has(multiplex.OptionSeq) || !out.Option.Has(multiplex.OptionBulk) {
			t.Fatalf("got %+v, want %+v", out, in)
		}
	})

	t.Run("End_OptionSeq", func(t *testing.T) {
		gid := [8]byte{0x99, 0x88, 0x77, 0x66, 0x55, 0x44, 0x33, 0x22}
		in := multiplex.FrameMetadata{
			SessionID: 7, SessionStatus: multiplex.SessionStatusEnd,
			Option: multiplex.OptionSeq, GlobalID: gid, Seq: 99,
		}
		out := roundTripXTCPMeta(t, in, nil)
		if out.SessionStatus != multiplex.SessionStatusEnd || out.GlobalID != gid || out.Seq != 99 {
			t.Fatalf("got %+v, want %+v", out, in)
		}
	})

	t.Run("V1_TCP_Unchanged", func(t *testing.T) {
		in := multiplex.FrameMetadata{
			Target: tcpTarget, SessionID: 3, SessionStatus: multiplex.SessionStatusNew, Option: multiplex.OptionData,
		}
		out := roundTripXTCPMeta(t, in, nil)
		if out.Target != tcpTarget || out.SessionID != 3 || out.Option != multiplex.OptionData || out.Seq != 0 {
			t.Fatalf("unexpected v1 TCP frame: %+v", out)
		}
	})

	t.Run("V1_XUDP_Unchanged", func(t *testing.T) {
		gid := [8]byte{0xde, 0xad, 0xbe, 0xef, 0x01, 0x02, 0x03, 0x04}
		in := multiplex.FrameMetadata{
			Target: udpTarget, SessionID: 5, SessionStatus: multiplex.SessionStatusNew,
			Option: multiplex.OptionData, GlobalID: gid,
		}
		out := roundTripXTCPMeta(t, in, &udpTarget)
		if out.Target != udpTarget || out.GlobalID != gid || out.Option.Has(multiplex.OptionSeq) {
			t.Fatalf("unexpected XUDP frame: %+v", out)
		}
	})

	t.Run("Invalid_OptionSeq_Rejected", func(t *testing.T) {
		wire := buf.New()
		defer wire.Release()
		var out multiplex.FrameMetadata

		for _, tc := range []multiplex.FrameMetadata{
			{Target: udpTarget, SessionID: 1, SessionStatus: multiplex.SessionStatusNew, Option: multiplex.OptionSeq, GlobalID: [8]byte{1, 2, 3, 4, 5, 6, 7, 8}},
			{SessionStatus: multiplex.SessionStatusKeepAlive, Option: multiplex.OptionSeq, GlobalID: [8]byte{1, 2, 3, 4, 5, 6, 7, 8}, Seq: 1},
		} {
			wire.Clear()
			if err := tc.WriteTo(wire); err != nil {
				t.Fatalf("WriteTo: %v", err)
			}
			if err := out.Unmarshal(bytes.NewReader(wire.Bytes()), false); err == nil {
				t.Fatalf("expected error for invalid OptionSeq frame %+v, got nil", tc)
			}
		}

		raw := make([]byte, 2+4+10) // metalen=14 (< 4 header + 16 OptionSeq bytes)
		binary.BigEndian.PutUint16(raw[0:2], 14)
		binary.BigEndian.PutUint16(raw[2:4], 1)
		raw[4] = byte(multiplex.SessionStatusKeep)
		raw[5] = byte(bitmask.Byte(multiplex.OptionSeq))
		if err := out.Unmarshal(bytes.NewReader(raw), false); err == nil {
			t.Fatal("expected error for truncated OptionSeq metadata, got nil")
		}
	})
}

func TestXTCPPolicyRegistry(t *testing.T) {
	def := multiplex.DefaultXTCPPolicy()
	if !def.Enabled || def.FastThreshold != 15<<10 || def.MaxReorderBytes != 4<<20 {
		t.Fatalf("unexpected default policy: %+v", def)
	}

	multiplex.RegisterXTCPPolicy("", def)
	if got := multiplex.LookupXTCPPolicy(""); got.Enabled {
		t.Fatalf("empty tag lookup = %+v, want zero", got)
	}
	multiplex.UnregisterXTCPPolicy("")

	tag := "xtcp-registry-test"
	t.Cleanup(func() { multiplex.UnregisterXTCPPolicy(tag) })
	if got := multiplex.LookupXTCPPolicy(tag); got.Enabled {
		t.Fatalf("lookup before register = %+v, want disabled", got)
	}

	custom := multiplex.XTCPPolicy{
		Enabled: true, FastThreshold: 8 << 10, BurstThreshold: 32 << 10,
		BurstWindow: 100 * time.Millisecond, MaxReorderBytes: 2 << 20,
	}
	multiplex.RegisterXTCPPolicy(tag, custom)
	if got := multiplex.LookupXTCPPolicy(tag); got != custom {
		t.Fatalf("lookup = %+v, want %+v", got, custom)
	}

	multiplex.UnregisterXTCPPolicy(tag)
	if got := multiplex.LookupXTCPPolicy(tag); got.Enabled {
		t.Fatalf("lookup after unregister = %+v, want disabled", got)
	}
}

func xtcpEchoDispatch(_ context.Context, _ net.Destination, link *buf.Link) error {
	defer common.Close(link.Writer)
	return buf.Copy(link.Reader, link.Writer)
}

func writeAllBytes(w buf.Writer, data []byte, chunkSize int) error {
	for len(data) > 0 {
		n := min(len(data), chunkSize)
		chunk := data[:n]
		var mb buf.MultiBuffer
		for len(chunk) > 0 {
			b := buf.New()
			k := min(len(chunk), buf.Size)
			if _, err := b.Write(chunk[:k]); err != nil {
				b.Release()
				buf.ReleaseMulti(mb)
				return err
			}
			mb = append(mb, b)
			chunk = chunk[k:]
		}
		if err := w.WriteMultiBuffer(mb); err != nil {
			return err
		}
		data = data[n:]
	}
	return nil
}

func readAllBytes(r buf.Reader) ([]byte, error) {
	var out bytes.Buffer
	for {
		mb, err := r.ReadMultiBuffer()
		for _, b := range mb {
			out.Write(b.Bytes())
			b.Release()
		}
		if err != nil {
			if err == io.EOF {
				return out.Bytes(), nil
			}
			return out.Bytes(), err
		}
	}
}

type delayedWriter struct {
	w     buf.Writer
	delay time.Duration
}

func (d *delayedWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	time.Sleep(d.delay)
	return d.w.WriteMultiBuffer(mb)
}

func (d *delayedWriter) Close() error { return common.Close(d.w) }

func newXTCPTestHarness(t *testing.T, tag string, carrierDelay func(lane int) time.Duration) (*multiplex.Client, *atomic.Int32) {
	t.Helper()
	var lanesOpened atomic.Int32
	serverCtx, cancelServer := context.WithCancel(context.Background())
	t.Cleanup(cancelServer)

	open := func(ctx context.Context) (context.Context, *buf.Link, error) {
		lane := int(lanesOpened.Add(1)) - 1
		serverLink, clientLink := newLinkPair()
		if carrierDelay != nil {
			if d := carrierDelay(lane); d > 0 {
				clientLink = &buf.Link{Reader: clientLink.Reader, Writer: &delayedWriter{w: clientLink.Writer, delay: d}}
			}
		}
		multiplex.NewServerWorker(serverCtx, xtcpEchoDispatch, serverLink)
		return ctx, clientLink, nil
	}

	client := multiplex.NewClientWithTag(serverCtx, &vless.Multiplex{
		MaxInnerConns: 16, MaxReuseTimes: 1024,
	}, "tcp", tag, open)
	return client, &lanesOpened
}

func runEchoStream(t *testing.T, client *multiplex.Client, dest net.Destination, writes [][]byte) {
	t.Helper()
	ctx := session.ContextWithOutbounds(context.Background(), []*session.Outbound{{Target: dest}})
	inR, inW := pipe.New(pipe.WithoutSizeLimit())
	outR, outW := pipe.New(pipe.WithoutSizeLimit())

	dispatchErr := make(chan error, 1)
	go func() {
		defer common.Close(outW)
		handled, err := client.Dispatch(ctx, &buf.Link{Reader: inR, Writer: outW})
		if !handled && err == nil {
			err = io.ErrUnexpectedEOF
		}
		dispatchErr <- err
	}()

	var expected bytes.Buffer
	writeErr := make(chan error, 1)
	go func() {
		defer common.Close(inW)
		for _, payload := range writes {
			if err := writeAllBytes(inW, payload, 16384); err != nil {
				writeErr <- err
				return
			}
		}
		writeErr <- nil
	}()
	for _, payload := range writes {
		expected.Write(payload)
	}

	got, readErr := readAllBytes(outR)
	if err := <-writeErr; err != nil {
		t.Errorf("write failed: %v", err)
		return
	}
	if readErr != nil {
		t.Errorf("read failed: %v", readErr)
		return
	}
	if err := <-dispatchErr; err != nil {
		t.Errorf("dispatch failed: %v", err)
		return
	}
	if !bytes.Equal(got, expected.Bytes()) {
		t.Errorf("echo mismatch: got %d bytes, want %d bytes", len(got), expected.Len())
	}
}

func randomBytes(t *testing.T, n int) []byte {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	return b
}

func TestXTCPE2EByteExact(t *testing.T) {
	tag := "xtcp-e2e-byte-exact"
	multiplex.RegisterXTCPPolicy(tag, multiplex.DefaultXTCPPolicy())
	t.Cleanup(func() { multiplex.UnregisterXTCPPolicy(tag) })

	client, lanesOpened := newXTCPTestHarness(t, tag, nil)
	dest := net.TCPDestination(net.DomainAddress("echo.example.test"), 443)
	writes := [][]byte{
		randomBytes(t, 512), randomBytes(t, 4<<10), randomBytes(t, 128<<10),
		randomBytes(t, 1024), randomBytes(t, 256<<10), randomBytes(t, 512),
	}
	runEchoStream(t, client, dest, writes)
	if got := lanesOpened.Load(); got != 2 {
		t.Fatalf("lanes opened = %d, want 2", got)
	}
}

func TestXTCPE2ENoHOLBlocking(t *testing.T) {
	tag := "xtcp-e2e-no-hol"
	multiplex.RegisterXTCPPolicy(tag, multiplex.DefaultXTCPPolicy())
	t.Cleanup(func() { multiplex.UnregisterXTCPPolicy(tag) })

	client, _ := newXTCPTestHarness(t, tag, func(lane int) time.Duration {
		if lane == 1 {
			return 250 * time.Millisecond
		}
		return 0
	})

	runEchoStream(t, client, net.TCPDestination(net.DomainAddress("warmup.example.test"), 80), [][]byte{randomBytes(t, 64)})

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		runEchoStream(t, client, net.TCPDestination(net.DomainAddress("bulk.example.test"), 443), [][]byte{randomBytes(t, 256<<10)})
	}()

	time.Sleep(30 * time.Millisecond)
	start := time.Now()
	runEchoStream(t, client, net.TCPDestination(net.DomainAddress("fast.example.test"), 443), [][]byte{randomBytes(t, 512)})
	elapsed := time.Since(start)
	wg.Wait()

	if elapsed >= 150*time.Millisecond {
		t.Fatalf("interactive stream took %v, want < 150ms (HOL blocked by bulk lane)", elapsed)
	}
}

func TestXTCPE2EConcurrentStreams(t *testing.T) {
	tag := "xtcp-e2e-concurrent"
	multiplex.RegisterXTCPPolicy(tag, multiplex.DefaultXTCPPolicy())
	t.Cleanup(func() { multiplex.UnregisterXTCPPolicy(tag) })

	client, _ := newXTCPTestHarness(t, tag, nil)

	const numStreams = 16
	var wg sync.WaitGroup
	wg.Add(numStreams)
	for i := range numStreams {
		go func() {
			defer wg.Done()
			dest := net.TCPDestination(net.DomainAddress("concurrent.example.test"), net.Port(1000+i))
			writes := [][]byte{
				randomBytes(t, 512+(i*137)%2048),
				randomBytes(t, 64<<10+(i%3)*(32<<10)),
				randomBytes(t, 1024),
			}
			runEchoStream(t, client, dest, writes)
		}()
	}
	wg.Wait()
}

func TestXTCPE2EWithResume(t *testing.T) {
	tag := "xtcp-e2e-with-resume"
	multiplex.RegisterXTCPPolicy(tag, multiplex.DefaultXTCPPolicy())
	multiplex.RegisterResumePolicy(tag, multiplex.DefaultResumePolicy())
	t.Cleanup(func() {
		multiplex.UnregisterXTCPPolicy(tag)
		multiplex.UnregisterResumePolicy(tag)
	})

	client, lanesOpened := newXTCPTestHarness(t, tag, nil)
	dest := net.TCPDestination(net.DomainAddress("resume-xtcp.example.test"), 443)
	writes := [][]byte{randomBytes(t, 1024), randomBytes(t, 128<<10), randomBytes(t, 2048)}
	runEchoStream(t, client, dest, writes)
	if got := lanesOpened.Load(); got != 2 {
		t.Fatalf("lanes opened = %d, want 2", got)
	}
}
