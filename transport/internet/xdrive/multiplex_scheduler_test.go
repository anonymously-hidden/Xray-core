package xdrive

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/xtaci/smux"
	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/transport/internet"
)

func TestMultiplexChoosesQuietCarrierAfterAnObservedBurst(t *testing.T) {
	first, second := &multiplexTrackedStream{}, &multiplexTrackedStream{}
	pool := &MultiplexClient{lanes: [2]multiplexLane{
		{mux: &streamCarrier{Session: &smux.Session{}, streams: map[*multiplexTrackedStream]struct{}{first: {}}}},
		{mux: &streamCarrier{Session: &smux.Session{}, streams: map[*multiplexTrackedStream]struct{}{second: {}}}},
	}}
	now := time.Now()
	first.observe(multiplexBulkBytes-1, now)
	if route, _ := pool.chooseLane(now); route != 0 {
		t.Fatal("an unclassified connection should use the first carrier")
	}
	first.observe(1, now)
	if route, busy := pool.chooseLane(now); route != 1 || busy != [2]int{1, 0} {
		t.Fatalf("after marking bulk got carrier %d with load %v", route, busy)
	}
	second.observe(multiplexBulkBytes, now)
	if _, busy := pool.chooseLane(now); busy != [2]int{1, 1} {
		t.Fatalf("both carriers are busy: got %v", busy)
	}
	if route, busy := pool.chooseLane(now.Add(multiplexBulkIdle)); route != 0 || busy != [2]int{} {
		t.Fatalf("an idle connection still counted as bulk: carrier %d, load %v", route, busy)
	}
}

func TestMultiplexDoesNotTreatSlowCumulativeBytesAsABurst(t *testing.T) {
	stream := &multiplexTrackedStream{}
	now := time.Now()
	for i := 0; i < 16; i++ {
		stream.observe(multiplexBulkBytes/2, now.Add(time.Duration(i)*multiplexBulkWindow))
	}
	if until := stream.bulkUntil.Load(); until != nil {
		t.Fatal("separated bursts should not accumulate indefinitely")
	}
}

func TestMultiplexFallsBackToExistingCarrierBeforeReturningStream(t *testing.T) {
	left, right := net.Pipe()
	server, err := smux.Server(right, multiplexConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	client, err := smux.Client(left, multiplexConfig())
	if err != nil {
		t.Fatal(err)
	}
	control, err := client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	peerControl, err := server.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	defer peerControl.Close()
	pool := NewMultiplexClient()
	defer pool.Close()
	busy := &multiplexTrackedStream{}
	busy.observe(multiplexBulkBytes, time.Now())
	pool.lanes[0].mux = &streamCarrier{Session: client, raw: left, control: control, abortGate: make(chan struct{}, 1), streams: map[*multiplexTrackedStream]struct{}{busy: {}}}
	settings := &internet.MemoryStreamConfig{ProtocolName: "missing-test-transport", ProtocolSettings: &Config{MultiplexSplit: "lazy"}}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	stream, err := pool.Dial(ctx, xnet.TCPDestination(xnet.LocalHostIP, 12345), settings)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	_ = server.SetDeadline(time.Now().Add(2 * time.Second))
	peer, err := server.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
}
