package xdrive

import (
	"io"
	"time"

	"github.com/xtaci/smux"
	"github.com/xtls/xray-core/common/errors"
)

func (l *Listener) acceptMultiplex(conn *Conn) {
	defer conn.Close()
	_ = conn.SetReadDeadline(time.Now().Add(15 * time.Second))
	var preface [len(multiplexPreface)]byte
	if _, err := io.ReadFull(conn, preface[:]); err != nil || string(preface[:]) != multiplexPreface {
		conn.fail(errors.New("invalid XDrive multiplex preface"))
		return
	}
	_ = conn.SetReadDeadline(time.Time{})
	mux, err := smux.Server(conn, multiplexConfig())
	if err != nil {
		return
	}
	defer mux.Close()
	for {
		stream, err := mux.AcceptStream()
		if err != nil {
			return
		}
		if mux.NumStreams() > 128 {
			_ = stream.Close()
			continue
		}
		l.addConn(stream)
	}
}
