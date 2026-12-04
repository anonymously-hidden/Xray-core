package xdrive

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/xtaci/smux"
)

type announcedWrite struct {
	net.Conn
	started chan struct{}
	once    sync.Once
}

func (c *announcedWrite) Write(p []byte) (int, error) {
	c.once.Do(func() { close(c.started) })
	return c.Conn.Write(p)
}

func TestCancelledStreamOpenPreservesCarrier(t *testing.T) {
	left, right := net.Pipe()
	defer right.Close()
	conn := &announcedWrite{Conn: left, started: make(chan struct{})}
	client, err := smux.Client(conn, multiplexConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := openStream(ctx, context.Background(), client.OpenStream)
		result <- err
	}()
	select {
	case <-conn.started:
	case <-time.After(2 * time.Second):
		t.Fatal("did not reach the blocked carrier write")
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("open error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stream open stayed blocked after cancellation")
	}

	server, err := smux.Server(right, multiplexConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	_ = server.SetDeadline(time.Now().Add(2 * time.Second))
	old, err := server.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	_ = old.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := old.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("cancelled stream read error = %v", err)
	}

	next, cancelNext := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelNext()
	clientStream, err := openStream(next, context.Background(), client.OpenStream)
	if err != nil {
		t.Fatal(err)
	}
	defer clientStream.Close()
	serverStream, err := server.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	defer serverStream.Close()
	_ = clientStream.SetDeadline(time.Now().Add(2 * time.Second))
	_ = serverStream.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.WriteString(clientStream, "next"); err != nil {
		t.Fatal(err)
	}
	var data [4]byte
	if _, err := io.ReadFull(serverStream, data[:]); err != nil || string(data[:]) != "next" {
		t.Fatalf("next stream received %q: %v", data, err)
	}
}
