package xdrive

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/stat"
)

func TestMultiplexHalfCloseAndAbortKeepNeighborAlive(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	settings := &internet.MemoryStreamConfig{ProtocolName: "xdrive", ProtocolSettings: &Config{
		Service: "local", RemoteFolder: t.TempDir(), Multiplex: true, PollIntervalMs: 12, FlushIntervalMs: 15,
	}}
	received := make(chan *multiplexInboundStream, 3)
	peer, err := Serve(ctx, net.LocalHostIP, 12345, settings, func(conn stat.Connection) {
		received <- conn.(*multiplexInboundStream)
	})
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	client := NewMultiplexClient()
	defer client.Close()
	open := func() (*multiplexClientStream, *multiplexInboundStream) {
		t.Helper()
		conn, err := client.Dial(ctx, net.TCPDestination(net.LocalHostIP, 12345), settings)
		if err != nil {
			t.Fatal(err)
		}
		left := conn.(*multiplexClientStream)
		_ = left.SetDeadline(time.Now().Add(4 * time.Second))
		select {
		case right := <-received:
			_ = right.SetDeadline(time.Now().Add(4 * time.Second))
			return left, right
		case <-ctx.Done():
			t.Fatal("server did not accept the stream")
			return nil, nil
		}
	}
	request := func(left *multiplexClientStream, right *multiplexInboundStream) {
		t.Helper()
		if _, err := io.WriteString(left, "request"); err != nil {
			t.Fatal(err)
		}
		if err := left.CloseWrite(); err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(right)
		if err != nil || string(b) != "request" {
			t.Fatalf("request = %q, err = %v", b, err)
		}
		if right.XDriveAbortContext().Err() != nil {
			t.Fatal("half-close canceled the response")
		}
	}
	answer := func(left *multiplexClientStream, right *multiplexInboundStream) {
		t.Helper()
		if _, err := io.WriteString(right, "response"); err != nil {
			t.Fatal(err)
		}
		if err := right.CloseWrite(); err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(left)
		if err != nil || string(b) != "response" {
			t.Fatalf("response = %q, err = %v", b, err)
		}
		_ = right.Close()
		_ = left.Close()
	}
	left, right := open()
	neighbor, neighborPeer := open()
	if left.carrier != neighbor.carrier {
		t.Fatal("streams are not sharing a carrier")
	}
	request(left, right)
	request(neighbor, neighborPeer)
	if err := left.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-right.XDriveAbortContext().Done():
	case <-ctx.Done():
		t.Fatal("abort after a write half-close did not reach the peer")
	}
	if neighborPeer.XDriveAbortContext().Err() != nil {
		t.Fatal("abort affected the neighboring stream")
	}
	answer(neighbor, neighborPeer)
}

func TestMultiplexAbortBurstAtDataCapacity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	settings := &internet.MemoryStreamConfig{ProtocolName: "xdrive", ProtocolSettings: &Config{
		Service: "local", RemoteFolder: t.TempDir(), Multiplex: true, PollIntervalMs: 12, FlushIntervalMs: 15,
	}}
	accepted := make(chan *multiplexInboundStream, 1)
	peer, err := Serve(ctx, net.LocalHostIP, 12345, settings, func(conn stat.Connection) {
		accepted <- conn.(*multiplexInboundStream)
	})
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	client := NewMultiplexClient()
	defer client.Close()
	var local [multiplexDataLimit]*multiplexClientStream
	var remote [multiplexDataLimit]*multiplexInboundStream
	for i := range local {
		conn, err := client.Dial(ctx, net.TCPDestination(net.LocalHostIP, 12345), settings)
		if err != nil {
			t.Fatal(err)
		}
		local[i] = conn.(*multiplexClientStream)
		select {
		case remote[i] = <-accepted:
		case <-ctx.Done():
			t.Fatalf("server accepted only %d data streams", i)
		}
	}
	const burst = 12
	var group sync.WaitGroup
	for _, stream := range local[:burst] {
		group.Go(func() {
			if err := stream.Close(); err != nil {
				t.Errorf("abort stream %d: %v", stream.ID(), err)
			}
		})
	}
	for _, stream := range remote[:burst] {
		select {
		case <-stream.XDriveAbortContext().Done():
		case <-ctx.Done():
			t.Fatalf("stream %d did not receive its abort at capacity", stream.ID())
		}
	}
	group.Wait()
	left, right := local[burst], remote[burst]
	_ = left.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.WriteString(right, "alive"); err != nil {
		t.Fatal(err)
	}
	var answer [5]byte
	if _, err := io.ReadFull(left, answer[:]); err != nil || string(answer[:]) != "alive" {
		t.Fatalf("neighbor = %q, err = %v", answer, err)
	}
}
