//go:build muxtrace

package multiplex

import (
	"context"
	"os"
	"strconv"
	"strings"
	"sync"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
)

type fpTuple struct {
	seq uint64
	sid uint16
	off uint64
	ln  int
	crc uint32
	dir string
}

const fpRingCap = 2048

var (
	traceMu       sync.Mutex
	traceSendRing []fpTuple
	traceSendOff  = map[*carrierGate]map[uint16]uint64{}
	traceRecvRing []fpTuple
	traceRecvOff  = map[*Session]uint64{}
	traceWrites   = map[[2]uint64]int{}
)

func fpAppendRing(ring []fpTuple, t fpTuple) []fpTuple {
	ring = append(ring, t)
	if len(ring) > fpRingCap {
		ring = append([]fpTuple(nil), ring[len(ring)-fpRingCap:]...)
	}
	return ring
}

func traceRetain(g *carrierGate, seq uint64, sid uint16, ln int, crc uint32) {
	traceMu.Lock()
	defer traceMu.Unlock()
	m := traceSendOff[g]
	if m == nil {
		m = map[uint16]uint64{}
		traceSendOff[g] = m
	}
	off := m[sid]
	m[sid] = off + uint64(ln)
	traceSendRing = fpAppendRing(traceSendRing, fpTuple{seq, sid, off, ln, crc, g.dir})
}

func traceAdmit(s *Session, n uint64, sid uint16, mb buf.MultiBuffer, dir string) {
	ln, crc := fpDigest(mb)
	traceMu.Lock()
	defer traceMu.Unlock()
	var off uint64
	if s != nil {
		if sid == 0 {
			sid = s.ID
		}
		off = traceRecvOff[s]
		traceRecvOff[s] = off + uint64(ln)
	}
	traceRecvRing = fpAppendRing(traceRecvRing, fpTuple{n, sid, off, ln, crc, dir})
}

func traceAdmitGenMismatch(gen, curGen uint64, sealed bool) {
	errors.LogInfo(context.Background(), "multiplex trace: stale admit gen ", gen, " cur ", curGen, " sealed ", sealed)
}

func traceReset() {
	traceMu.Lock()
	defer traceMu.Unlock()
	traceSendRing = nil
	traceRecvRing = nil
	traceSendOff = map[*carrierGate]map[uint16]uint64{}
	traceRecvOff = map[*Session]uint64{}
	traceWrites = map[[2]uint64]int{}
}

func traceLogRecv(prefix string, snapRx uint64) {
	traceMu.Lock()
	defer traceMu.Unlock()
	errors.LogInfo(context.Background(), "multiplex trace: ", prefix, " snapRx ", snapRx, " recvRing ", len(traceRecvRing))
	for _, t := range traceRecvRing {
		errors.LogInfo(context.Background(), "multiplex trace: ", prefix, " recv seq ", t.seq, " sid ", t.sid, " off ", t.off, " len ", t.ln, " crc ", t.crc, " dir ", t.dir)
	}
}

func traceDumpAdopt(path string, snapRx, peerRx uint64) {
	if path == "" {
		path = os.Getenv("XRAY_MUXTRACE_ADOPT_LOG")
	}
	if path == "" {
		return
	}
	traceMu.Lock()
	defer traceMu.Unlock()
	var sb strings.Builder
	sb.WriteString("=== adopt snapRx ")
	sb.WriteString(strconv.FormatUint(snapRx, 10))
	sb.WriteString(" peerRx ")
	sb.WriteString(strconv.FormatUint(peerRx, 10))
	sb.WriteString("\n")
	for _, t := range traceRecvRing {
		sb.WriteString("R ")
		writeTuple(&sb, t)
	}
	for _, t := range traceSendRing {
		sb.WriteString("S ")
		writeTuple(&sb, t)
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return
	}
	defer f.Close()
	f.WriteString(sb.String())
}

func writeTuple(sb *strings.Builder, t fpTuple) {
	sb.WriteString(strconv.FormatUint(t.seq, 10))
	sb.WriteByte(' ')
	sb.WriteString(strconv.Itoa(int(t.sid)))
	sb.WriteByte(' ')
	sb.WriteString(strconv.FormatUint(t.off, 10))
	sb.WriteByte(' ')
	sb.WriteString(strconv.Itoa(t.ln))
	sb.WriteByte(' ')
	sb.WriteString(strconv.FormatUint(uint64(t.crc), 10))
	sb.WriteByte(' ')
	sb.WriteString(t.dir)
	sb.WriteByte('\n')
}

func traceWriteCount(epoch, seq uint64) {
	traceMu.Lock()
	defer traceMu.Unlock()
	k := [2]uint64{epoch, seq}
	n := traceWrites[k] + 1
	traceWrites[k] = n
	if n > 1 {
		errors.LogInfo(context.Background(), "multiplex trace: ERROR double write epoch ", epoch, " seq ", seq)
	}
}

func traceLogFlush(id uint64, label string, seqs []uint64) {
	n := len(seqs)
	if n > 8 {
		seqs = seqs[:8]
	}
	errors.LogInfo(context.Background(), "multiplex trace: flush#", id, " ", label, " flushed ", n, " seqs ", seqs)
}

func traceLogSendWindow(prefix string, peerRx uint64) {
	traceMu.Lock()
	defer traceMu.Unlock()
	errors.LogInfo(context.Background(), "multiplex trace: ", prefix, " peerRx ", peerRx, " sendRing ", len(traceSendRing))
	for _, t := range traceSendRing {
		errors.LogInfo(context.Background(), "multiplex trace: ", prefix, " send seq ", t.seq, " sid ", t.sid, " off ", t.off, " len ", t.ln, " crc ", t.crc, " dir ", t.dir)
	}
}
