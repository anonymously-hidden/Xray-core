package multiplex_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/bitmask"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/pipe"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/proxy/vless/multiplex"
)

func TestResumePolicyDefaults(t *testing.T) {
	p := multiplex.DefaultResumePolicy()
	if !p.Enabled || p.SuspendTimeout != 10*time.Second || p.MaxStreamBuffer != 256*1024 || p.MaxWorkerBuffer != 4*1024*1024 {
		t.Fatalf("bad defaults: %+v", p)
	}
	if multiplex.DisabledPolicy().Enabled {
		t.Fatal("disabled policy must be flag-off")
	}
}

func TestCountedStatus(t *testing.T) {
	if !multiplex.CountedStatus(multiplex.SessionStatusNew) || !multiplex.CountedStatus(multiplex.SessionStatusKeep) || !multiplex.CountedStatus(multiplex.SessionStatusEnd) {
		t.Fatal("New/Keep/End must be counted")
	}
	if multiplex.CountedStatus(multiplex.SessionStatusKeepAlive) || multiplex.CountedStatus(multiplex.SessionStatusResume) || multiplex.CountedStatus(multiplex.SessionStatusAck) {
		t.Fatal("KeepAlive/Resume/Ack must not be counted")
	}
}

func TestResumeRegistry(t *testing.T) {
	defer multiplex.UnregisterResumePolicy("test-tag-1")
	multiplex.RegisterResumePolicy("test-tag-1", multiplex.DefaultResumePolicy())
	if !multiplex.LookupResumePolicy("test-tag-1").Enabled {
		t.Fatal("registry lookup failed")
	}
	if multiplex.LookupResumePolicy("missing-tag").Enabled {
		t.Fatal("default must stay disabled")
	}
	multiplex.UnregisterResumePolicy("test-tag-1")
	if multiplex.LookupResumePolicy("test-tag-1").Enabled {
		t.Fatal("unregistered tag must revert to disabled")
	}
}

func TestResumeFrameRejectsShort(t *testing.T) {
	if _, err := multiplex.DecodeResumeForTest([]byte{1, 2, 3}); err == nil {
		t.Fatal("short resume payload must be rejected")
	}
	if _, err := multiplex.DecodeAckForTest([]byte{1}); err == nil {
		t.Fatal("short ack payload must be rejected")
	}
}

func TestResumeRoundTrip(t *testing.T) {
	rp := multiplex.ResumePayload{Epoch: 1791393943700713701, RxCount: 42}
	for i := range rp.Token {
		rp.Token[i] = byte(i + 1)
	}
	enc := multiplex.EncodeResumeForTest(rp)
	raw := append([]byte(nil), enc.Bytes()...)
	enc.Release()
	if got, err := multiplex.DecodeResumeForTest(raw); err != nil || got != rp {
		t.Fatalf("resume round trip: got=%+v err=%v want=%+v", got, err, rp)
	}

	ap := multiplex.AckPayload{RxCount: 99}
	enca := multiplex.EncodeAckForTest(ap)
	rawa := append([]byte(nil), enca.Bytes()...)
	enca.Release()
	if gota, err := multiplex.DecodeAckForTest(rawa); err != nil || gota != ap {
		t.Fatalf("ack round trip: got=%+v err=%v want=%+v", gota, err, ap)
	}
}

func TestResumeDecodeIgnoresTrailingBytes(t *testing.T) {
	rp := multiplex.ResumePayload{Epoch: 7, RxCount: 3}
	enc := multiplex.EncodeResumeForTest(rp)
	raw := append(append([]byte(nil), enc.Bytes()...), 0xde, 0xad, 0xbe, 0xef)
	enc.Release()
	if got, err := multiplex.DecodeResumeForTest(raw); err != nil || got != rp {
		t.Fatalf("trailing-bytes decode: got=%+v err=%v want=%+v", got, err, rp)
	}
}

func FuzzDecodeResume(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{1, 2, 3})
	f.Add(make([]byte, 32))
	f.Add(make([]byte, 64))
	f.Fuzz(func(t *testing.T, p []byte) {
		_, err := multiplex.DecodeResumeForTest(p)
		if len(p) < 32 && err == nil {
			t.Fatal("short resume payload accepted")
		}
		if len(p) >= 32 && err != nil {
			t.Fatal("valid resume payload rejected:", err)
		}
	})
}

func FuzzDecodeAck(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{1})
	f.Add(make([]byte, 8))
	f.Add(make([]byte, 24))
	f.Fuzz(func(t *testing.T, p []byte) {
		_, err := multiplex.DecodeAckForTest(p)
		if len(p) < 8 && err == nil {
			t.Fatal("short ack payload accepted")
		}
		if len(p) >= 8 && err != nil {
			t.Fatal("valid ack payload rejected:", err)
		}
	})
}

func TestCountedFrameMatrix(t *testing.T) {
	const (
		tcp = byte(multiplex.TargetNetworkTCP)
		udp = byte(multiplex.TargetNetworkUDP)
	)
	cases := []struct {
		name    string
		status  multiplex.SessionStatus
		opt     bitmask.Byte
		metaLen int
		netByte byte
		hasNet  bool
		want    bool
	}{
		{"New/TCP", multiplex.SessionStatusNew, 0, 8, tcp, true, true},
		{"New/UDP", multiplex.SessionStatusNew, 0, 8, udp, true, false},
		{"New/no-net", multiplex.SessionStatusNew, 0, 4, 0, false, false},
		{"Keep/Data", multiplex.SessionStatusKeep, 1, 4, 0, false, true},
		{"Keep/Data/TCP", multiplex.SessionStatusKeep, 1, 8, tcp, true, true},
		{"Keep/Data/UDP", multiplex.SessionStatusKeep, 1, 8, udp, true, false},
		{"Keep/no-Data", multiplex.SessionStatusKeep, 0, 4, 0, false, false},
		{"End", multiplex.SessionStatusEnd, 0, 4, 0, false, true},
		{"KeepAlive", multiplex.SessionStatusKeepAlive, 1, 4, 0, false, false},
		{"Resume", multiplex.SessionStatusResume, 1, 4, 0, false, false},
		{"Ack", multiplex.SessionStatusAck, 1, 4, 0, false, false},
	}
	for _, c := range cases {
		if got := multiplex.CountedFrameForTest(c.status, c.opt, c.metaLen, c.netByte, c.hasNet); got != c.want {
			t.Errorf("%s: got %v want %v", c.name, got, c.want)
		}
	}
}

func TestParseMetaPrefixEdges(t *testing.T) {
	if _, _, _, _, _, ok := multiplex.ParseMetaPrefixForTest(nil); ok {
		t.Fatal("empty buffer must fail")
	}
	if _, _, _, _, _, ok := multiplex.ParseMetaPrefixForTest([]byte{0, 4, 0, 1, 2}); ok {
		t.Fatal("5-byte buffer must fail")
	}
	if _, _, _, _, _, ok := multiplex.ParseMetaPrefixForTest([]byte{0, 10, 0, 1, 2, 1, 1, 1}); ok {
		t.Fatal("metaLen overrun must fail")
	}
	st, opt, metaLen, _, hasNet, ok := multiplex.ParseMetaPrefixForTest([]byte{0, 4, 0, 9, byte(multiplex.SessionStatusNew), 1})
	if !ok || st != multiplex.SessionStatusNew || opt != multiplex.OptionData || metaLen != 4 || hasNet {
		t.Fatalf("minimal meta misparsed: %v %v %d %v %v", st, opt, metaLen, hasNet, ok)
	}
	_, _, _, netByte, hasNet, ok := multiplex.ParseMetaPrefixForTest([]byte{0, 5, 0, 9, byte(multiplex.SessionStatusNew), 1, byte(multiplex.TargetNetworkTCP)})
	if !ok || !hasNet || netByte != byte(multiplex.TargetNetworkTCP) {
		t.Fatalf("network byte misparsed: %v %v %v", netByte, hasNet, ok)
	}
}

func resumeTokenForTest(fill byte) [16]byte {
	var t [16]byte
	for i := range t {
		t[i] = fill + byte(i)
	}
	return t
}

func TestHandoverLifecycle(t *testing.T) {
	multiplex.HsResetForTest()
	defer multiplex.HsResetForTest()
	if n := multiplex.HsLenForTest(); n != 0 {
		t.Fatalf("table not empty after reset: %d", n)
	}

	tok := resumeTokenForTest(0xA0)
	if _, _, _, _, ok := multiplex.HsTakeForTest(tok); ok {
		t.Fatal("unknown token take must fail")
	}
	multiplex.HsPutForTest(tok, 10, 7, 5, "u1")
	if n := multiplex.HsLenForTest(); n != 1 {
		t.Fatalf("put not stored: %d", n)
	}
	if tx, rx, epoch, user, ok := multiplex.HsPeekForTest(tok); !ok || tx != 10 || rx != 7 || epoch != 5 || user != "u1" {
		t.Fatalf("peek mismatch: %d %d %d %q %v", tx, rx, epoch, user, ok)
	}
	if tx, rx, epoch, user, ok := multiplex.HsTakeForTest(tok); !ok || tx != 10 || rx != 7 || epoch != 5 || user != "u1" {
		t.Fatalf("take mismatch: %d %d %d %q %v", tx, rx, epoch, user, ok)
	}
	if _, _, _, _, ok := multiplex.HsTakeForTest(tok); ok {
		t.Fatal("double take must fail")
	}
	multiplex.HsPutBackForTest(tok, 10, 7, 5, "u1")
	if _, _, _, _, ok := multiplex.HsPeekForTest(tok); !ok {
		t.Fatal("put-back must restore the entry")
	}
}

func TestHandoverAdopt(t *testing.T) {
	multiplex.HsResetForTest()
	defer multiplex.HsResetForTest()

	tok := resumeTokenForTest(0xB0)
	if _, _, _, _, found, err := multiplex.HsAdoptForTest(tok, multiplex.ResumePayload{Epoch: 6, RxCount: 1}, "u1"); found || err != nil {
		t.Fatalf("unknown token adopt = (found=%v, err=%v), want (false, nil)", found, err)
	}

	multiplex.HsPutForTest(tok, 10, 7, 5, "u1")
	if _, _, _, _, found, err := multiplex.HsAdoptForTest(tok, multiplex.ResumePayload{Epoch: 5, RxCount: 1}, "u1"); !found || err == nil {
		t.Fatalf("stale epoch adopt = (found=%v, err=%v), want (true, non-nil)", found, err)
	}
	if multiplex.HsLenForTest() != 1 {
		t.Fatal("failed adopt must keep entry parked")
	}

	tx, rx, epoch, user, found, err := multiplex.HsAdoptForTest(tok, multiplex.ResumePayload{Epoch: 6, RxCount: 10}, "u1")
	if err != nil || !found || tx != 10 || rx != 7 || epoch != 5 || user != "u1" {
		t.Fatalf("valid adopt mismatch: tx=%d rx=%d epoch=%d user=%q found=%v err=%v", tx, rx, epoch, user, found, err)
	}
	if multiplex.HsLenForTest() != 0 {
		t.Fatal("successful adopt must consume entry")
	}
}

func TestHandoverCapacity(t *testing.T) {
	multiplex.HsResetForTest()
	defer multiplex.HsResetForTest()
	var tok [16]byte
	for i := 0; i < 1100; i++ {
		tok[0] = byte(i)
		tok[1] = byte(i >> 8)
		multiplex.HsPutForTest(tok, uint64(i), 0, 1, "")
	}
	if n := multiplex.HsLenForTest(); n > 1024 {
		t.Fatalf("table exceeded cap: %d", n)
	}
}

func TestValidateRebindMatrix(t *testing.T) {
	base := multiplex.ResumePayload{Epoch: 6, RxCount: 10}
	if err := multiplex.ValidateRebindForTest(10, 5, "a", base, "a"); err != nil {
		t.Fatal("valid rebind rejected:", err)
	}
	if err := multiplex.ValidateRebindForTest(0, 0, "", multiplex.ResumePayload{Epoch: 1}, ""); err != nil {
		t.Fatal("empty-user rebind rejected:", err)
	}
	if err := multiplex.ValidateRebindForTest(10, 5, "a", multiplex.ResumePayload{Epoch: 5, RxCount: 1}, "a"); err == nil || !strings.Contains(err.Error(), "stale") {
		t.Fatalf("equal epoch err = %v, want stale", err)
	}
	if err := multiplex.ValidateRebindForTest(10, 5, "a", multiplex.ResumePayload{Epoch: 4, RxCount: 1}, "a"); err == nil {
		t.Fatal("older epoch must be stale")
	}
	if err := multiplex.ValidateRebindForTest(10, 5, "a", multiplex.ResumePayload{Epoch: 6, RxCount: 11}, "a"); err == nil || !strings.Contains(err.Error(), "beyond") {
		t.Fatalf("count beyond sent err = %v, want beyond", err)
	}
	if err := multiplex.ValidateRebindForTest(10, 5, "a", base, "b"); err == nil || !strings.Contains(err.Error(), "mismatch") {
		t.Fatalf("user mismatch err = %v, want mismatch", err)
	}
	if err := multiplex.ValidateRebindForTest(10, 5, "a", base, ""); err == nil {
		t.Fatal("anonymous inbound must not adopt authenticated user")
	}
	if err := multiplex.ValidateRebindForTest(10, 5, "", base, "a"); err == nil {
		t.Fatal("authenticated inbound must not adopt anonymous park")
	}
}

func TestHalfOpenTrippedMatrix(t *testing.T) {
	if multiplex.HalfOpenTrippedForTest(0, 10*time.Second, 10*time.Second, 4*time.Second) {
		t.Fatal("no unacked bytes must not trip")
	}
	if !multiplex.HalfOpenTrippedForTest(100, 5*time.Second, 5*time.Second, 4*time.Second) {
		t.Fatal("stalled acks with old unacked data must trip")
	}
	if multiplex.HalfOpenTrippedForTest(100, 4*time.Second, 5*time.Second, 4*time.Second) {
		t.Fatal("trip must be strictly past the timeout")
	}
	if multiplex.HalfOpenTrippedForTest(100, 5*time.Second, 4*time.Second, 4*time.Second) {
		t.Fatal("age must be strictly past the timeout")
	}
	if multiplex.HalfOpenTrippedForTest(100, 5*time.Second, 0, 4*time.Second) {
		t.Fatal("young unacked data must veto")
	}
	if multiplex.HalfOpenTrippedForTest(100, 0, 5*time.Second, 4*time.Second) {
		t.Fatal("fresh acks must veto")
	}
}

var errTestCarrierDead = errors.New("test carrier dead")

type flakyCarrierForTest struct {
	mu       sync.Mutex
	failLeft int
	frames   [][]byte
}

func (w *flakyCarrierForTest) WriteMultiBuffer(mb buf.MultiBuffer) error {
	raw := collectBytes(mb)
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.failLeft > 0 {
		w.failLeft--
		return errTestCarrierDead
	}
	w.frames = append(w.frames, raw)
	return nil
}

func (w *flakyCarrierForTest) recorded() [][]byte {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([][]byte(nil), w.frames...)
}

func countedFrameBytesForTest(t *testing.T, sid uint16, status multiplex.SessionStatus, payload string) buf.MultiBuffer {
	t.Helper()
	meta := multiplex.FrameMetadata{SessionID: sid, SessionStatus: status, Option: multiplex.OptionData}
	if status == multiplex.SessionStatusNew {
		meta.Target = net.TCPDestination(net.DomainAddress("example.com"), 80)
	}
	b := buf.New()
	if err := meta.WriteTo(b); err != nil {
		t.Fatal("meta WriteTo failed:", err)
	}
	if payload == "" {
		return buf.MultiBuffer{b}
	}
	p := buf.New()
	if _, err := p.Write([]byte(payload)); err != nil {
		t.Fatal("payload write failed:", err)
	}
	return buf.MultiBuffer{b, p}
}

func TestGateTransientLossRetriedInOrder(t *testing.T) {
	done := make(chan struct{})
	defer close(done)
	carrier := &flakyCarrierForTest{failLeft: 3}
	g := multiplex.NewGateForTest(carrier, done, multiplex.DefaultResumePolicy())
	for i := 1; i <= 5; i++ {
		if err := g.WriteMultiBuffer(countedFrameBytesForTest(t, uint16(i), multiplex.SessionStatusNew, fmt.Sprintf("msg-%d", i))); err != nil {
			t.Fatalf("frame %d not absorbed: %v", i, err)
		}
	}
	if got := g.TxCount(); got != 5 {
		t.Fatalf("TxCount = %d, want 5", got)
	}
	frames := carrier.recorded()
	if len(frames) != 5 {
		t.Fatalf("recorded %d frames, want 5", len(frames))
	}
	for i, f := range frames {
		if want := fmt.Sprintf("msg-%d", i+1); !bytes.Contains(f, []byte(want)) {
			t.Fatalf("frame %d out of order or corrupt: %q", i, f)
		}
	}
	if g.UnackedBytes() == 0 {
		t.Fatal("retained bytes must stay until acked")
	}
	multiplex.GateAckForTest(g, 5)
	if g.UnackedBytes() != 0 {
		t.Fatal("full ack must free all retained bytes")
	}
}

func TestGateSuspendBlocksUntilResume(t *testing.T) {
	done := make(chan struct{})
	defer close(done)
	carrier := &flakyCarrierForTest{}
	g := multiplex.NewGateForTest(carrier, done, multiplex.DefaultResumePolicy())
	multiplex.GateSuspendForTest(g, true)
	res := make(chan error, 1)
	go func() {
		res <- g.WriteMultiBuffer(countedFrameBytesForTest(t, 1, multiplex.SessionStatusNew, "held"))
	}()
	select {
	case err := <-res:
		t.Fatalf("write passed while suspended: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	if len(carrier.recorded()) != 0 {
		t.Fatal("nothing may forward while suspended")
	}
	multiplex.GateSuspendForTest(g, false)
	select {
	case err := <-res:
		if err != nil {
			t.Fatal("write failed after resume:", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("write stuck after resume")
	}
	frames := carrier.recorded()
	if len(frames) != 1 || !bytes.Contains(frames[0], []byte("held")) {
		t.Fatalf("resumed write lost or duplicated: %q", frames)
	}
	multiplex.GateAckForTest(g, 1)
	if g.UnackedBytes() != 0 {
		t.Fatal("ack must free the resumed frame")
	}
}

func TestGateAckFreesAndFlushReplaysSuffix(t *testing.T) {
	done := make(chan struct{})
	defer close(done)
	carrier := &flakyCarrierForTest{}
	g := multiplex.NewGateForTest(carrier, done, multiplex.DefaultResumePolicy())
	for i := 1; i <= 3; i++ {
		if err := g.WriteMultiBuffer(countedFrameBytesForTest(t, uint16(i), multiplex.SessionStatusKeep, fmt.Sprintf("k%d", i))); err != nil {
			t.Fatalf("frame %d not absorbed: %v", i, err)
		}
	}
	before := g.UnackedBytes()
	if before == 0 {
		t.Fatal("nothing retained")
	}
	multiplex.GateAckForTest(g, 2)
	after := g.UnackedBytes()
	if after == 0 || after >= before {
		t.Fatalf("partial ack must free a prefix: before %d after %d", before, after)
	}
	rebind := &flakyCarrierForTest{}
	multiplex.GateSwapTargetForTest(g, rebind)
	if err := multiplex.GateFlushSinceForTest(g, 2); err != nil {
		t.Fatal("flush failed:", err)
	}
	frames := rebind.recorded()
	if len(frames) != 1 || !bytes.Contains(frames[0], []byte("k3")) {
		t.Fatalf("rebind must replay exactly the unacked suffix: %q", frames)
	}
}

func TestGateCapBlocksUntilDone(t *testing.T) {
	policy := multiplex.DefaultResumePolicy()
	policy.MaxWorkerBuffer = 16
	done := make(chan struct{})
	g := multiplex.NewGateForTest(&flakyCarrierForTest{}, done, policy)
	res := make(chan error, 1)
	go func() {
		res <- g.WriteMultiBuffer(countedFrameBytesForTest(t, 1, multiplex.SessionStatusNew, "this-payload-far-exceeds-sixteen-bytes"))
	}()
	select {
	case err := <-res:
		t.Fatalf("cap-blocked write returned early: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(done)
	select {
	case err := <-res:
		if err == nil {
			t.Fatal("closed worker must surface an error")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cap-blocked write ignored worker close")
	}
}

func TestGateAckCoalescedWhileSuspended(t *testing.T) {
	done := make(chan struct{})
	defer close(done)
	carrier := &flakyCarrierForTest{}
	g := multiplex.NewGateForTest(carrier, done, multiplex.DefaultResumePolicy())
	multiplex.GateSuspendForTest(g, true)
	multiplex.GateWriteAckForTest(g, 3, 300)
	multiplex.GateWriteAckForTest(g, 7, 700)
	multiplex.GateWriteAckForTest(g, 6, 600)
	if err := multiplex.GateFlushSinceForTest(g, 99); err != nil {
		t.Fatal("flush failed:", err)
	}
	var all []byte
	for _, f := range carrier.recorded() {
		all = append(all, f...)
	}
	if len(all) < 16 {
		t.Fatalf("coalesced ack missing: %d bytes", len(all))
	}
	if got := binary.BigEndian.Uint64(all[len(all)-16 : len(all)-8]); got != 7 {
		t.Fatalf("coalesced ack = %d, want 7", got)
	}
	if got := binary.BigEndian.Uint64(all[len(all)-8:]); got != 700 {
		t.Fatalf("coalesced ack hash = %d, want 700", got)
	}
}

func TestGateConcurrentWritersExactOnce(t *testing.T) {
	done := make(chan struct{})
	defer close(done)
	carrier := &flakyCarrierForTest{failLeft: 20}
	g := multiplex.NewGateForTest(carrier, done, multiplex.DefaultResumePolicy())
	const writers, perWriter = 8, 25
	var wg sync.WaitGroup
	errs := make(chan error, writers*perWriter)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				if err := g.WriteMultiBuffer(countedFrameBytesForTest(t, uint16(w), multiplex.SessionStatusNew, fmt.Sprintf("w%d-f%d", w, i))); err != nil {
					errs <- err
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal("concurrent write failed:", err)
	}
	if got := g.TxCount(); got != writers*perWriter {
		t.Fatalf("TxCount = %d, want %d", got, writers*perWriter)
	}
	seen := make(map[string]int)
	for _, f := range carrier.recorded() {
		seen[string(f)]++
	}
	if len(seen) != writers*perWriter {
		t.Fatalf("recorded %d distinct frames, want %d", len(seen), writers*perWriter)
	}
	for payload, n := range seen {
		if n != 1 {
			t.Fatalf("frame %q delivered %d times", payload, n)
		}
	}
	multiplex.GateAckForTest(g, writers*perWriter)
	if g.UnackedBytes() != 0 {
		t.Fatal("full ack must free everything")
	}
}

func TestGateGarbageFrameIgnored(t *testing.T) {
	done := make(chan struct{})
	defer close(done)
	carrier := &flakyCarrierForTest{}
	g := multiplex.NewGateForTest(carrier, done, multiplex.DefaultResumePolicy())
	garbage := buf.New()
	_, _ = garbage.Write([]byte{0x01})
	if err := g.WriteMultiBuffer(buf.MultiBuffer{garbage}); err != nil {
		t.Fatal("garbage frame must be ignored:", err)
	}
	if g.TxCount() != 0 || g.UnackedBytes() != 0 {
		t.Fatal("garbage must not be counted or retained")
	}
	if err := g.WriteMultiBuffer(countedFrameBytesForTest(t, 1, multiplex.SessionStatusNew, "after-garbage")); err != nil {
		t.Fatal("valid frame after garbage failed:", err)
	}
	frames := carrier.recorded()
	if g.TxCount() != 1 || len(frames) != 2 || !bytes.Contains(frames[1], []byte("after-garbage")) {
		t.Fatal("gate stuck after garbage frame")
	}
}

func TestGateAckAfterFlushFreesAll(t *testing.T) {
	done := make(chan struct{})
	defer close(done)
	g := multiplex.NewGateForTest(&flakyCarrierForTest{}, done, multiplex.DefaultResumePolicy())
	for i := 1; i <= 3; i++ {
		if err := g.WriteMultiBuffer(countedFrameBytesForTest(t, uint16(i), multiplex.SessionStatusKeep, fmt.Sprintf("q%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	rebind := &flakyCarrierForTest{}
	multiplex.GateSwapTargetForTest(g, rebind)
	if err := multiplex.GateFlushSinceForTest(g, 0); err != nil {
		t.Fatal("flush failed:", err)
	}
	if len(rebind.recorded()) != 3 {
		t.Fatalf("flush must replay all 3, got %d", len(rebind.recorded()))
	}
	multiplex.GateAckForTest(g, 3)
	if g.UnackedBytes() != 0 {
		t.Fatal("ack-after-flush must free all retained bytes")
	}
}

func TestGateReserveDoesNotStallOthers(t *testing.T) {
	done := make(chan struct{})
	defer close(done)
	policy := multiplex.DefaultResumePolicy()
	policy.MaxWorkerBuffer = 64 * 1024 * 1024
	policy.MaxStreamBuffer = 256
	g := multiplex.NewGateForTest(&flakyCarrierForTest{}, done, policy)
	bulkDone := make(chan error, 1)
	go func() {
		bulkDone <- g.WriteMultiBuffer(countedFrameBytesForTest(t, 1, multiplex.SessionStatusNew, strings.Repeat("B", 1024)))
	}()
	select {
	case err := <-bulkDone:
		t.Fatalf("bulk write returned early: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	smallDone := make(chan error, 1)
	go func() {
		smallDone <- g.WriteMultiBuffer(countedFrameBytesForTest(t, 2, multiplex.SessionStatusNew, "s"))
	}()
	select {
	case err := <-smallDone:
		if err != nil {
			t.Fatal("small stream stalled behind bulk reserve:", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("small stream head-of-line blocked by bulk cap-block")
	}
}

func TestGateUnackedAge(t *testing.T) {
	done := make(chan struct{})
	defer close(done)
	g := multiplex.NewGateForTest(&flakyCarrierForTest{}, done, multiplex.DefaultResumePolicy())
	if age := multiplex.GateUnackedAgeForTest(g); age != 0 {
		t.Fatalf("empty gate age = %v, want 0", age)
	}
	if err := g.WriteMultiBuffer(countedFrameBytesForTest(t, 1, multiplex.SessionStatusNew, "aged")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	if age := multiplex.GateUnackedAgeForTest(g); age < 20*time.Millisecond {
		t.Fatalf("retained frame age = %v, want >= 20ms", age)
	}
	multiplex.GateAckForTest(g, 1)
	if age := multiplex.GateUnackedAgeForTest(g); age != 0 {
		t.Fatalf("acked gate age = %v, want 0", age)
	}
}

func TestGateConcurrentFlushStaysConsistent(t *testing.T) {
	done := make(chan struct{})
	defer close(done)
	carrier := &flakyCarrierForTest{}
	g := multiplex.NewGateForTest(carrier, done, multiplex.DefaultResumePolicy())
	const n = 6
	for i := 1; i <= n; i++ {
		mb := countedFrameBytesForTest(t, 1, multiplex.SessionStatusKeep, string([]byte{byte(0xC0 + i), byte(i), byte(i >> 8)}))
		if err := g.WriteMultiBuffer(mb); err != nil {
			t.Fatalf("frame %d not absorbed: %v", i, err)
		}
	}
	multiplex.GateSuspendForTest(g, true)
	var wg sync.WaitGroup
	for k := 0; k < 4; k++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = multiplex.GateFlushSinceForTest(g, 0)
		}()
	}
	wg.Wait()
	seen := map[string]bool{}
	for _, f := range carrier.recorded() {
		seen[string(f)] = true
	}
	if len(seen) != n {
		t.Fatalf("forwarded %d distinct frames, want %d", len(seen), n)
	}
	before := len(carrier.recorded())
	multiplex.GateAckForTest(g, 4)
	_ = multiplex.GateFlushSinceForTest(g, 4)
	if got := len(carrier.recorded()[before:]); got != 2 {
		t.Fatalf("suffix replay forwarded %d frames, want 2", got)
	}
}

func TestGateVerifyRxHashDrift(t *testing.T) {
	done := make(chan struct{})
	defer close(done)
	g := multiplex.NewGateForTest(&flakyCarrierForTest{}, done, multiplex.DefaultResumePolicy())
	for _, p := range []string{"alpha", "beta", "gamma"} {
		if err := g.WriteMultiBuffer(countedFrameBytesForTest(t, 7, multiplex.SessionStatusKeep, p)); err != nil {
			t.Fatalf("frame %q not absorbed: %v", p, err)
		}
	}
	tipSeq, tip, _, _ := multiplex.GateHashStateForTest(g)
	if tipSeq != 3 {
		t.Fatalf("tip seq = %d, want 3", tipSeq)
	}
	if ok, drift := multiplex.GateVerifyRxHashForTest(g, tipSeq, tip); !ok || drift {
		t.Fatalf("exact tip: ok=%v drift=%v", ok, drift)
	}
	if ok, drift := multiplex.GateVerifyRxHashForTest(g, tipSeq, tip^1); !ok || !drift {
		t.Fatalf("tampered tip: ok=%v drift=%v", ok, drift)
	}
	if ok, drift := multiplex.GateVerifyRxHashForTest(g, 999, 12345); ok || drift {
		t.Fatalf("out-of-window seq: ok=%v drift=%v", ok, drift)
	}
	multiplex.GateAckForTest(g, tipSeq)
	_, _, baseSeq, base := multiplex.GateHashStateForTest(g)
	if baseSeq != tipSeq {
		t.Fatalf("base seq = %d, want %d", baseSeq, tipSeq)
	}
	if ok, drift := multiplex.GateVerifyRxHashForTest(g, baseSeq, base); !ok || drift {
		t.Fatalf("base checkpoint: ok=%v drift=%v", ok, drift)
	}
}

type blockingCarrierForTest struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (w *blockingCarrierForTest) WriteMultiBuffer(mb buf.MultiBuffer) error {
	buf.ReleaseMulti(mb)
	w.once.Do(func() { close(w.entered) })
	<-w.release
	return nil
}

func TestGateFlushStaleEpochDoesNotAckOrUnsuspend(t *testing.T) {
	done := make(chan struct{})
	defer close(done)
	g := multiplex.NewGateForTest(&flakyCarrierForTest{}, done, multiplex.DefaultResumePolicy())
	for i := 1; i <= 3; i++ {
		if err := g.WriteMultiBuffer(countedFrameBytesForTest(t, 1, multiplex.SessionStatusKeep, "frame")); err != nil {
			t.Fatal(err)
		}
	}
	multiplex.GateSuspendForTest(g, true)
	blk := &blockingCarrierForTest{entered: make(chan struct{}), release: make(chan struct{})}
	multiplex.GateSwapTargetForTest(g, blk)
	ep1 := multiplex.GateTargetEpochForTest(g)

	flushErr := make(chan error, 1)
	go func() { flushErr <- multiplex.GateFlushSinceEpochForTest(g, 0, ep1) }()
	<-blk.entered
	multiplex.GateSwapTargetForTest(g, &flakyCarrierForTest{})
	close(blk.release)

	if err := <-flushErr; err == nil {
		t.Fatal("epoch-aborted flush must return an error")
	}
	if multiplex.GateAckAndUnsuspendForTest(g, ep1, 3) {
		t.Fatal("stale epoch must not ack or unsuspend")
	}
	if !multiplex.GateIsSuspendedForTest(g) {
		t.Fatal("gate must remain suspended after stale flush abort")
	}
	if g.UnackedBytes() == 0 {
		t.Fatal("stale epoch must not free retained frames")
	}
}

func TestGateSwapDoneWakesReserveWaiter(t *testing.T) {
	done1, done2 := make(chan struct{}), make(chan struct{})
	policy := multiplex.DefaultResumePolicy()
	policy.MaxWorkerBuffer = 16
	g := multiplex.NewGateForTest(&flakyCarrierForTest{}, done1, policy)

	res := make(chan error, 1)
	go func() {
		res <- g.WriteMultiBuffer(countedFrameBytesForTest(t, 1, multiplex.SessionStatusNew, "payload-exceeds-16-bytes-easily"))
	}()
	time.Sleep(50 * time.Millisecond)

	multiplex.GateSwapDoneForTest(g, done2)
	close(done2)
	select {
	case err := <-res:
		if err == nil {
			t.Fatal("expected error after swapped done closed")
		}
	case <-time.After(3 * time.Second):
		close(done1)
		t.Fatal("cap-blocked reserve leaked after swapDone + close(done2)")
	}
}

func TestGateZeroPolicyDefaultsAndCompaction(t *testing.T) {
	done := make(chan struct{})
	defer close(done)
	g := multiplex.NewGateForTest(&flakyCarrierForTest{}, done, multiplex.ResumePolicy{Enabled: true})
	for i := 1; i <= 400; i++ {
		if err := g.WriteMultiBuffer(countedFrameBytesForTest(t, 1, multiplex.SessionStatusKeep, "x")); err != nil {
			t.Fatalf("write %d failed: %v", i, err)
		}
		if i%50 == 0 {
			tipSeq, tip, _, _ := multiplex.GateHashStateForTest(g)
			if ok, drift := multiplex.GateVerifyRxHashForTest(g, tipSeq, tip); !ok || drift {
				t.Fatalf("hash verify failed at %d: ok=%v drift=%v", i, ok, drift)
			}
			multiplex.GateAckForTest(g, uint64(i))
		}
	}
	if g.UnackedBytes() != 0 {
		t.Fatalf("expected 0 unacked bytes, got %d", g.UnackedBytes())
	}
	if c := multiplex.GateFramesCapForTest(g); c > 256 {
		t.Fatalf("retained slice backing array was not compacted: cap=%d", c)
	}
}

func TestRxStateAdmitGeneration(t *testing.T) {
	r := multiplex.NewRxStateForTest()
	mb := countedFrameBytesForTest(t, 9, multiplex.SessionStatusKeep, "gen-probe")
	if n, ok := multiplex.RxAdmitForTest(r, 0, true, 9, mb); !ok || n != 1 {
		t.Fatalf("fresh admit = (%d, %v), want (1, true)", n, ok)
	}
	multiplex.RxSealForTest(r)
	if _, ok := multiplex.RxAdmitForTest(r, 0, true, 9, mb); ok {
		t.Fatal("sealed admit must drop")
	}
	if g := multiplex.RxNewGenerationForTest(r); g != 1 {
		t.Fatalf("new generation = %d, want 1", g)
	}
	if _, ok := multiplex.RxAdmitForTest(r, 0, true, 9, mb); ok {
		t.Fatal("stale-generation admit must drop")
	}
	if n, ok := multiplex.RxAdmitForTest(r, 1, true, 9, mb); !ok || n != 2 {
		t.Fatalf("current-generation admit = (%d, %v), want (2, true)", n, ok)
	}
}

type dribbleReaderForTest struct {
	chunks [][]byte
	cut    bool
	calls  int
}

func (r *dribbleReaderForTest) ReadMultiBuffer() (buf.MultiBuffer, error) {
	if r.calls >= len(r.chunks) {
		if r.cut {
			return nil, errors.New("carrier cut")
		}
		return nil, io.EOF
	}
	b := buf.FromBytes(r.chunks[r.calls])
	r.calls++
	return buf.MultiBuffer{b}, nil
}

func collectBytes(mb buf.MultiBuffer) []byte {
	var out []byte
	for _, b := range mb {
		out = append(out, b.Bytes()...)
	}
	buf.ReleaseMulti(mb)
	return out
}

func TestReadFullPayloadDribbles(t *testing.T) {
	mb, err := multiplex.ReadFullPayloadForTest(&dribbleReaderForTest{
		chunks: [][]byte{{0, 6}, []byte("he"), []byte("llo"), []byte("!")},
	})
	if err != nil {
		t.Fatal("dribbled payload must assemble:", err)
	}
	if got := collectBytes(mb); string(got) != "hello!" {
		t.Fatalf("assembled %q, want %q", got, "hello!")
	}
}

func TestReadFullPayloadCutDiscardsPrefix(t *testing.T) {
	if _, err := multiplex.ReadFullPayloadForTest(&dribbleReaderForTest{
		chunks: [][]byte{{0, 6}, []byte("he")},
		cut:    true,
	}); err == nil {
		t.Fatal("cut payload must error")
	}
}

func TestReadFullPayloadTruncatedEOF(t *testing.T) {
	if _, err := multiplex.ReadFullPayloadForTest(&dribbleReaderForTest{
		chunks: [][]byte{{0, 6}, []byte("he")},
	}); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("truncated payload err = %v, want ErrUnexpectedEOF", err)
	}
}

func TestReadFullPayloadEmpty(t *testing.T) {
	mb, err := multiplex.ReadFullPayloadForTest(&dribbleReaderForTest{chunks: [][]byte{{0, 0}}})
	if err != nil {
		t.Fatal("zero-length payload must not error:", err)
	}
	if got := collectBytes(mb); len(got) != 0 {
		t.Fatalf("empty payload gave %d bytes", len(got))
	}
}

func TestV2StatusesDoNotAliasV1(t *testing.T) {
	if byte(multiplex.SessionStatusResume) != 0x05 || byte(multiplex.SessionStatusAck) != 0x06 {
		t.Fatal("v2 statuses must stay 0x05/0x06")
	}
	for _, s := range []multiplex.SessionStatus{multiplex.SessionStatusNew, multiplex.SessionStatusKeep, multiplex.SessionStatusEnd, multiplex.SessionStatusKeepAlive} {
		if s == multiplex.SessionStatusResume || s == multiplex.SessionStatusAck {
			t.Fatalf("v1 status %02x aliases a v2 status", byte(s))
		}
	}
	for _, status := range []multiplex.SessionStatus{multiplex.SessionStatusResume, multiplex.SessionStatusAck} {
		meta := multiplex.FrameMetadata{SessionID: 9, SessionStatus: status, Option: multiplex.OptionData}
		b := buf.New()
		if err := meta.WriteTo(b); err != nil {
			t.Fatal("v2 meta WriteTo failed:", err)
		}
		raw := append([]byte(nil), b.Bytes()...)
		b.Release()
		nb := buf.New()
		_, _ = nb.Write(raw[2:])
		var back multiplex.FrameMetadata
		if err := back.UnmarshalFromBuffer(nb, false); err != nil {
			t.Fatal("v1 parser must read v2 meta structurally:", err)
		}
		nb.Release()
		if back.SessionID != 9 || back.SessionStatus != status || back.Option != multiplex.OptionData {
			t.Fatalf("v2 meta corrupted: %+v", back)
		}
	}
}

func TestV2FailConsecutive(t *testing.T) {
	key := "failkey-test.invalid"
	multiplex.ClearV2FailsForTest(key)
	defer multiplex.ClearV2FailsForTest(key)
	if n := multiplex.RecordV2FailForTest(key); n != 1 {
		t.Fatalf("first fail = %d, want 1", n)
	}
	if n := multiplex.RecordV2FailForTest(key); n != 2 {
		t.Fatalf("second fail = %d, want 2", n)
	}
	multiplex.ClearV2FailsForTest(key)
	if n := multiplex.RecordV2FailForTest(key); n != 1 {
		t.Fatalf("fail after clear = %d, want 1", n)
	}
}

func TestV2BanTTL(t *testing.T) {
	host := "v2ban-test.invalid"
	if multiplex.IsV2BannedForTest(host) {
		t.Fatal("fresh host must not be banned")
	}
	multiplex.BanV2ForTest(host, 50*time.Millisecond)
	if !multiplex.IsV2BannedForTest(host) {
		t.Fatal("ban must apply")
	}
	if multiplex.IsV2BannedForTest("other.invalid") {
		t.Fatal("ban must be per-host")
	}
	time.Sleep(60 * time.Millisecond)
	if multiplex.IsV2BannedForTest(host) {
		t.Fatal("ban must expire")
	}
}

func TestV2BanKeyScopesPerTag(t *testing.T) {
	addr := net.DomainAddress("v1.mux.cool")
	k1 := multiplex.V2BanKeyForTest("ws-out", addr)
	k2 := multiplex.V2BanKeyForTest("tg-out", addr)
	if k1 == k2 {
		t.Fatal("ban key must differ per outbound tag")
	}
	multiplex.BanV2ForTest(k1, time.Minute)
	if !multiplex.IsV2BannedForTest(k1) || multiplex.IsV2BannedForTest(k2) {
		t.Fatal("ban must scope per outbound tag")
	}
}

func TestFallbackV1Matrix(t *testing.T) {
	if !multiplex.ShouldFallbackV1ForTest(true, false, time.Second) {
		t.Fatal("connected death with no reply must fall back to v1")
	}
	if multiplex.ShouldFallbackV1ForTest(true, true, time.Second) {
		t.Fatal("a reply proves v2")
	}
	if multiplex.ShouldFallbackV1ForTest(false, false, time.Second) {
		t.Fatal("dial failure must not fall back")
	}
	if multiplex.ShouldFallbackV1ForTest(true, false, 6*time.Second) {
		t.Fatal("old carrier must not fall back")
	}
}

// ---- E2E client <-> server resume tests ----

func echoDispatch(ctx context.Context, _ net.Destination, link *buf.Link) error {
	go func() {
		_ = buf.Copy(link.Reader, link.Writer)
		_ = common.Close(link.Writer)
	}()
	go func() {
		<-ctx.Done()
		common.Interrupt(link.Reader)
		common.Interrupt(link.Writer)
	}()
	return nil
}

func drainReader(r buf.Reader) {
	go func() {
		for {
			mb, err := r.ReadMultiBuffer()
			if err != nil {
				return
			}
			buf.ReleaseMulti(mb)
		}
	}()
}

func writeFramedPayload(t *testing.T, w buf.Writer, meta multiplex.FrameMetadata, payload *buf.Buffer) {
	t.Helper()
	fb := buf.New()
	if err := meta.WriteTo(fb); err != nil {
		t.Fatal(err)
	}
	if payload == nil {
		if err := w.WriteMultiBuffer(buf.MultiBuffer{fb}); err != nil {
			t.Fatal(err)
		}
		return
	}
	if _, err := serial.WriteUint16(fb, uint16(payload.Len())); err != nil {
		t.Fatal(err)
	}
	if err := w.WriteMultiBuffer(buf.MultiBuffer{fb, payload}); err != nil {
		t.Fatal(err)
	}
}

func writeKeepFrames(t *testing.T, w buf.Writer, sid uint16, payload []byte, count int) {
	t.Helper()
	meta := multiplex.FrameMetadata{SessionID: sid, SessionStatus: multiplex.SessionStatusKeep, Option: multiplex.OptionData}
	for i := 0; i < count; i++ {
		pb := buf.New()
		_, _ = pb.Write(payload)
		writeFramedPayload(t, w, meta, pb)
	}
}

type e2eCarrierHarness struct {
	mu       sync.Mutex
	failLeft int
	kill     func()
	stops    []func()
	servers  []*multiplex.ServerWorker
}

func (h *e2eCarrierHarness) open(ctx context.Context) (context.Context, *buf.Link, error) {
	h.mu.Lock()
	if h.failLeft > 0 {
		h.failLeft--
		h.mu.Unlock()
		return nil, nil, errors.New("injected dial failure")
	}
	h.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}

	cUpR, cUpW := pipe.New(pipe.WithSizeLimit(64 * 1024))
	cDnR, cDnW := pipe.New(pipe.WithSizeLimit(64 * 1024))
	sUpR, sUpW := pipe.New(pipe.WithSizeLimit(64 * 1024))
	sDnR, sDnW := pipe.New(pipe.WithSizeLimit(64 * 1024))

	carrierCtx, carrierCancel := context.WithCancel(ctx)
	srvCtx, srvCancel := context.WithCancel(context.Background())
	srv := multiplex.NewServerWorker(srvCtx, echoDispatch, &buf.Link{Reader: sUpR, Writer: sDnW})

	var once sync.Once
	stop := func() {
		once.Do(func() {
			carrierCancel()
			srvCancel()
			cUpR.Interrupt()
			_ = cUpW.Close()
			cDnR.Interrupt()
			_ = cDnW.Close()
			sUpR.Interrupt()
			_ = sUpW.Close()
			sDnR.Interrupt()
			_ = sDnW.Close()
		})
	}

	h.mu.Lock()
	h.servers = append(h.servers, srv)
	h.kill = stop
	h.stops = append(h.stops, stop)
	h.mu.Unlock()

	go func() { _ = fragmentPump(cUpR, sUpW); stop() }()
	go func() { _ = fragmentPump(sDnR, cDnW); stop() }()
	go func() { <-ctx.Done(); stop() }()

	return carrierCtx, &buf.Link{Reader: cDnR, Writer: cUpW}, nil
}

func fragmentPump(src buf.Reader, dst buf.Writer) error {
	for {
		mb, err := src.ReadMultiBuffer()
		if err != nil {
			buf.ReleaseMulti(mb)
			return err
		}
		for _, b := range mb {
			raw := b.Bytes()
			for len(raw) > 0 {
				n := 1 + int(raw[0])%32
				if n > len(raw) {
					n = len(raw)
				}
				cp := append([]byte(nil), raw[:n]...)
				if werr := dst.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes(cp)}); werr != nil {
					buf.ReleaseMulti(mb)
					return werr
				}
				raw = raw[n:]
			}
		}
		buf.ReleaseMulti(mb)
	}
}

func (h *e2eCarrierHarness) killCurrent() {
	h.mu.Lock()
	k := h.kill
	h.mu.Unlock()
	if k != nil {
		k()
	}
}

func (h *e2eCarrierHarness) closeAll() {
	h.mu.Lock()
	stops := append([]func(){}, h.stops...)
	servers := append([]*multiplex.ServerWorker{}, h.servers...)
	h.mu.Unlock()
	for _, s := range stops {
		s()
	}
	for _, srv := range servers {
		_ = srv.Close()
	}
}

func (h *e2eCarrierHarness) serverCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.servers)
}

func (h *e2eCarrierHarness) lastServer() *multiplex.ServerWorker {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.servers) == 0 {
		return nil
	}
	return h.servers[len(h.servers)-1]
}

type e2eFixture struct {
	pool       *multiplex.Pool
	poolCancel context.CancelFunc
	appUpW     *pipe.Writer
	appDnR     *pipe.Reader
	sessCancel context.CancelFunc
	dispDone   chan error
}

func testResumePolicy() multiplex.ResumePolicy {
	p := multiplex.DefaultResumePolicy()
	p.SuspendTimeout = 30 * time.Second
	p.RedialDelays = []time.Duration{50 * time.Millisecond, 100 * time.Millisecond, 200 * time.Millisecond}
	return p
}

func newE2EFixture(t *testing.T, h *e2eCarrierHarness, policy multiplex.ResumePolicy, tag string) *e2eFixture {
	t.Helper()
	poolCtx, poolCancel := context.WithCancel(context.Background())
	pool := multiplex.NewPoolWithResume(poolCtx, multiplex.ClientStrategy{MaxInnerConns: 8}, policy, tag, h.open)

	appUpR, appUpW := pipe.New(pipe.WithSizeLimit(64 * 1024))
	appDnR, appDnW := pipe.New(pipe.WithSizeLimit(64 * 1024))
	sessCtx, sessCancel := context.WithCancel(session.ContextWithOutbounds(context.Background(), []*session.Outbound{
		{Target: net.TCPDestination(net.DomainAddress("example.com"), 80)},
	}))

	dispDone := make(chan error, 1)
	go func() {
		dispDone <- multiplex.Dispatch(sessCtx, &buf.Link{Reader: appUpR, Writer: appDnW}, pool.Admit)
	}()

	deadline := time.Now().Add(testTimeout(5 * time.Second))
	for len(multiplex.PoolWorkersForTest(pool)) == 0 {
		if time.Now().After(deadline) {
			poolCancel()
			sessCancel()
			t.Fatal("pool never published a client worker")
		}
		time.Sleep(5 * time.Millisecond)
	}

	return &e2eFixture{pool: pool, poolCancel: poolCancel, appUpW: appUpW, appDnR: appDnR, sessCancel: sessCancel, dispDone: dispDone}
}

func (fx *e2eFixture) close() {
	fx.sessCancel()
	_ = fx.appUpW.Close()
	fx.appDnR.Interrupt()
	fx.poolCancel()
	for _, w := range multiplex.PoolWorkersForTest(fx.pool) {
		_ = w.Close()
	}
}

func writeChunk(t *testing.T, w buf.Writer, payload []byte) {
	t.Helper()
	if err := w.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes(payload)}); err != nil {
		t.Fatal("app write failed:", err)
	}
}

func readExactly(t *testing.T, r *pipe.Reader, n int, timeout time.Duration) []byte {
	t.Helper()
	var acc []byte
	deadline := time.Now().Add(timeout)
	for len(acc) < n {
		mb, err := r.ReadMultiBufferTimeout(time.Until(deadline))
		if err != nil {
			t.Fatalf("app read failed after %d/%d bytes: %v", len(acc), n, err)
		}
		acc = append(acc, collectBytes(mb)...)
	}
	return acc
}

func TestResumeE2EMidPayload(t *testing.T) {
	defer multiplex.HsResetForTest()
	defer multiplex.LiveRegResetForTest()

	h := &e2eCarrierHarness{}
	fx := newE2EFixture(t, h, testResumePolicy(), "e2e-mid-payload")
	defer fx.close()
	defer h.closeAll()

	const chunks, chunkSize = 32, 8 * 1024
	var sent []byte
	for i := 0; i < chunks; i++ {
		sent = append(sent, bytes.Repeat([]byte{byte(i)}, chunkSize)...)
	}
	total := len(sent)

	var echoed []byte
	var echoMu sync.Mutex
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		for {
			echoMu.Lock()
			n := len(echoed)
			echoMu.Unlock()
			if n >= total {
				return
			}
			mb, err := fx.appDnR.ReadMultiBufferTimeout(testTimeout(15 * time.Second))
			if err != nil {
				return
			}
			time.Sleep(5 * time.Millisecond)
			got := collectBytes(mb)
			echoMu.Lock()
			echoed = append(echoed, got...)
			echoMu.Unlock()
		}
	}()

	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		for i := 0; i < chunks; i++ {
			if err := fx.appUpW.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes(sent[i*chunkSize : (i+1)*chunkSize])}); err != nil {
				return
			}
		}
	}()

	deadline := time.Now().Add(testTimeout(15 * time.Second))
	for {
		echoMu.Lock()
		n := len(echoed)
		echoMu.Unlock()
		if n >= 64*1024 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("receiver stalled before kill threshold (%d/%d)", n, total)
		}
		time.Sleep(5 * time.Millisecond)
	}

	h.killCurrent()
	echoMu.Lock()
	atKill := len(echoed)
	echoMu.Unlock()

	joinDone := make(chan struct{})
	go func() { <-writerDone; <-readerDone; close(joinDone) }()
	select {
	case <-joinDone:
	case <-time.After(testTimeout(45 * time.Second)):
		t.Fatal("mid-payload flow stalled")
	}

	echoMu.Lock()
	final := echoed
	echoMu.Unlock()
	if atKill >= total {
		t.Fatalf("kill landed after full echo (%d/%d)", atKill, total)
	}
	if !bytes.Equal(final, sent) {
		off := -1
		for i := range final {
			if i >= len(sent) || final[i] != sent[i] {
				off = i
				break
			}
		}
		t.Fatalf("byte-exact mismatch: got %d, want %d, first diff at %d", len(final), total, off)
	}
}

func TestResumeE2EStaleReaderGen(t *testing.T) {
	defer multiplex.HsResetForTest()
	defer multiplex.LiveRegResetForTest()

	h := &e2eCarrierHarness{}
	fx := newE2EFixture(t, h, testResumePolicy(), "e2e-stale-gen")
	defer fx.close()
	defer h.closeAll()

	w := multiplex.PoolWorkersForTest(fx.pool)[0]

	ping1 := []byte("before-swap-stale-gen")
	writeChunk(t, fx.appUpW, ping1)
	if got := readExactly(t, fx.appDnR, len(ping1), testTimeout(10*time.Second)); !bytes.Equal(got, ping1) {
		t.Fatalf("pre-kill echo mismatch: %q", got)
	}

	oldGen := multiplex.WorkerRxGenForTest(w)
	h.killCurrent()
	ping2 := []byte("after-swap-stale-gen")
	writeChunk(t, fx.appUpW, ping2)
	if got := readExactly(t, fx.appDnR, len(ping2), testTimeout(20*time.Second)); !bytes.Equal(got, ping2) {
		t.Fatalf("post-rebind echo mismatch: %q", got)
	}
	if newGen := multiplex.WorkerRxGenForTest(w); newGen == oldGen {
		t.Fatalf("expected rx generation to advance after swap, still %d", oldGen)
	}

	rxBefore := multiplex.WorkerRxValueForTest(w)
	staleR, staleW := pipe.New(pipe.WithSizeLimit(64 * 1024))
	writeKeepFrames(t, staleW, 1, []byte("stale-duplicate-frame"), 3)
	_ = staleW.Close()

	staleDone := make(chan struct{})
	go func() {
		defer close(staleDone)
		multiplex.WorkerRunClientV2ForTest(w, context.Background(), oldGen, staleR)
	}()
	select {
	case <-staleDone:
	case <-time.After(testTimeout(5 * time.Second)):
		t.Fatal("stale reader loop did not exit promptly")
	}

	if rxAfter := multiplex.WorkerRxValueForTest(w); rxAfter != rxBefore {
		t.Fatalf("stale reader advanced rx from %d to %d", rxBefore, rxAfter)
	}
	if mb, err := fx.appDnR.ReadMultiBufferTimeout(200 * time.Millisecond); err == nil {
		buf.ReleaseMulti(mb)
		t.Fatal("stale reader delivered surplus bytes to live session")
	}
}

func TestResumeE2EOldServerFallsBackFast(t *testing.T) {
	defer multiplex.HsResetForTest()
	defer multiplex.LiveRegResetForTest()

	tag := "oldserver-v1-fallback-test"
	defer multiplex.ClearV2FailsForTest(tag)
	defer multiplex.BanV2ForTest(tag, -time.Second)

	oldServerOpen := func(ctx context.Context) (context.Context, *buf.Link, error) {
		upR, upW := pipe.New(pipe.WithSizeLimit(64 * 1024))
		dnR, dnW := pipe.New(pipe.WithSizeLimit(64 * 1024))
		cCtx, cancel := context.WithCancel(ctx)
		go func() {
			defer cancel()
			defer dnW.Close()
			defer upR.Interrupt()
			if mb, err := upR.ReadMultiBuffer(); err == nil {
				buf.ReleaseMulti(mb)
			}
		}()
		return cCtx, &buf.Link{Reader: dnR, Writer: upW}, nil
	}

	policy := testResumePolicy()
	policy.NoV2CacheTTL = time.Minute

	for strike := 1; strike <= 3; strike++ {
		poolCtx, poolCancel := context.WithCancel(context.Background())
		pool := multiplex.NewPoolWithResume(poolCtx, multiplex.ClientStrategy{MaxInnerConns: 8}, policy, tag, oldServerOpen)

		appUpR, appUpW := pipe.New(pipe.WithSizeLimit(64 * 1024))
		appDnR, appDnW := pipe.New(pipe.WithSizeLimit(64 * 1024))
		sessCtx, sessCancel := context.WithCancel(session.ContextWithOutbounds(context.Background(), []*session.Outbound{
			{Target: net.TCPDestination(net.DomainAddress("example.com"), 80)},
		}))

		dispDone := make(chan error, 1)
		go func() {
			dispDone <- multiplex.Dispatch(sessCtx, &buf.Link{Reader: appUpR, Writer: appDnW}, pool.Admit)
		}()

		select {
		case <-dispDone:
		case <-time.After(testTimeout(5 * time.Second)):
			sessCancel()
			poolCancel()
			t.Fatalf("strike %d: old-server rejection did not fail fast", strike)
		}

		for _, w := range multiplex.PoolWorkersForTest(pool) {
			if w.IsSuspended() {
				t.Fatalf("strike %d: instant-death handshake suspended instead of falling back", strike)
			}
		}

		sessCancel()
		_ = appUpW.Close()
		appDnR.Interrupt()
		poolCancel()
	}

	if !multiplex.IsV2BannedForTest(tag) {
		t.Fatal("expected v2 to be banned after 3 consecutive old-server strikes")
	}
}

func TestResumeE2ECloseInterruptsReboundCarrier(t *testing.T) {
	defer multiplex.HsResetForTest()
	defer multiplex.LiveRegResetForTest()

	h := &e2eCarrierHarness{}
	fx := newE2EFixture(t, h, testResumePolicy(), "e2e-close-rebound")
	defer h.closeAll()

	writeChunk(t, fx.appUpW, []byte("before-kill"))
	if got := readExactly(t, fx.appDnR, len("before-kill"), testTimeout(5*time.Second)); string(got) != "before-kill" {
		t.Fatalf("got %q", got)
	}

	h.killCurrent()
	writeChunk(t, fx.appUpW, []byte("after-rebind"))
	if got := readExactly(t, fx.appDnR, len("after-rebind"), testTimeout(15*time.Second)); string(got) != "after-rebind" {
		t.Fatalf("got %q", got)
	}

	if h.serverCount() < 2 {
		t.Fatalf("expected at least 2 server workers, got %d", h.serverCount())
	}
	reboundSrv := h.lastServer()
	if err := multiplex.PoolWorkersForTest(fx.pool)[0].Close(); err != nil {
		t.Fatal(err)
	}

	select {
	case <-reboundSrv.WaitClosed():
	case <-time.After(testTimeout(5 * time.Second)):
		t.Fatal("rebound carrier was not torn down on ClientWorker.Close()")
	}
	fx.close()
}

func TestClientReadLoopExitsAfterRealSwap(t *testing.T) {
	defer multiplex.HsResetForTest()
	defer multiplex.LiveRegResetForTest()

	downR, downW := pipe.New(pipe.WithSizeLimit(64 * 1024))
	upR, upW := pipe.New(pipe.WithSizeLimit(64 * 1024))
	defer downW.Close()
	defer upR.Interrupt()
	drainReader(upR)

	physCtx, physCancel := context.WithCancel(context.Background())
	worker := multiplex.NewResumableClientWorkerForTest(
		context.Background(), physCtx, physCancel,
		buf.Link{Reader: downR, Writer: upW},
		multiplex.ClientStrategy{MaxInnerConns: 8}, testResumePolicy(), "read-loop-swap-test", nil,
	)
	defer worker.Close()

	appUpR, _ := pipe.New(pipe.WithSizeLimit(64 * 1024))
	appDnR, appDnW := pipe.New(pipe.WithSizeLimit(64 * 1024))
	ctx := session.ContextWithOutbounds(context.Background(), []*session.Outbound{
		{Target: net.TCPDestination(net.DomainAddress("example.com"), 80)},
	})
	if !worker.TryAdmit(ctx, multiplex.NewSession(ctx, &buf.Link{Reader: appUpR, Writer: appDnW})) {
		t.Fatal("TryAdmit rejected")
	}

	before := multiplex.WorkerRxValueForTest(worker)
	oldGen := multiplex.WorkerRxGenForTest(worker)
	if multiplex.WorkerBumpRxGenForTest(worker) == oldGen {
		t.Fatalf("expected bumped generation, still %d", oldGen)
	}

	staleR, staleW := pipe.New(pipe.WithSizeLimit(64 * 1024))
	writeKeepFrames(t, staleW, 1, []byte("swap-probe"), 3)
	_ = staleW.Close()

	done := make(chan struct{})
	go func() {
		defer close(done)
		multiplex.WorkerRunClientV2ForTest(worker, context.Background(), oldGen, staleR)
	}()
	select {
	case <-done:
	case <-time.After(testTimeout(3 * time.Second)):
		t.Fatal("stale client read loop did not exit after generation swap")
	}

	if after := multiplex.WorkerRxValueForTest(worker); after != before {
		t.Fatalf("stale reader advanced rx from %d to %d", before, after)
	}
	if mb, err := appDnR.ReadMultiBufferTimeout(150 * time.Millisecond); err == nil {
		buf.ReleaseMulti(mb)
		t.Fatal("stale reader delivered frames to live session after swap")
	}
}

func startV2ServerWithSession(t *testing.T) (*multiplex.ServerWorker, *pipe.Writer, [16]byte) {
	t.Helper()
	upR, upW := pipe.New(pipe.WithSizeLimit(64 * 1024))
	dnR, dnW := pipe.New(pipe.WithSizeLimit(64 * 1024))
	t.Cleanup(func() { dnR.Interrupt() })
	drainReader(dnR)

	sw := multiplex.NewServerWorker(context.Background(), echoDispatch, &buf.Link{Reader: upR, Writer: dnW})
	t.Cleanup(func() { _ = sw.Close() })

	tok, err := multiplex.NewToken()
	if err != nil {
		t.Fatal(err)
	}
	writeFramedPayload(t, upW,
		multiplex.FrameMetadata{SessionStatus: multiplex.SessionStatusResume, Option: multiplex.OptionData},
		multiplex.EncodeResumeForTest(multiplex.ResumePayload{Token: tok, Epoch: 1, RxCount: 0, HasHash: true}),
	)
	writeFramedPayload(t, upW, multiplex.FrameMetadata{
		SessionID:     1,
		SessionStatus: multiplex.SessionStatusNew,
		Target:        net.TCPDestination(net.DomainAddress("example.com"), 80),
	}, nil)
	time.Sleep(50 * time.Millisecond)
	return sw, upW, tok
}

func TestResumeTruncatedFrameParks(t *testing.T) {
	defer multiplex.HsResetForTest()
	defer multiplex.LiveRegResetForTest()

	sw, upW, tok := startV2ServerWithSession(t)

	km := multiplex.FrameMetadata{SessionID: 1, SessionStatus: multiplex.SessionStatusKeep, Option: multiplex.OptionData}
	kb := buf.New()
	if err := km.WriteTo(kb); err != nil {
		t.Fatal(err)
	}
	pay := buf.New()
	_, _ = serial.WriteUint16(pay, 100)
	_, _ = pay.Write([]byte("0123456789"))
	if err := upW.WriteMultiBuffer(buf.MultiBuffer{kb, pay}); err != nil {
		t.Fatal(err)
	}
	_ = upW.Close()

	select {
	case <-sw.WaitClosed():
	case <-time.After(testTimeout(3 * time.Second)):
		t.Fatal("server worker did not exit after truncated frame")
	}
	if _, _, _, _, ok := multiplex.HsPeekForTest(tok); !ok {
		t.Fatal("truncated frame did not park server worker into handover table")
	}
}

func TestClientRejectsOverRangeAck(t *testing.T) {
	defer multiplex.HsResetForTest()
	defer multiplex.LiveRegResetForTest()

	downR, downW := pipe.New(pipe.WithSizeLimit(64 * 1024))
	upR, upW := pipe.New(pipe.WithSizeLimit(64 * 1024))
	defer downW.Close()
	defer upR.Interrupt()
	drainReader(upR)

	physCtx, physCancel := context.WithCancel(context.Background())
	worker := multiplex.NewResumableClientWorkerForTest(
		context.Background(), physCtx, physCancel,
		buf.Link{Reader: downR, Writer: upW},
		multiplex.ClientStrategy{MaxInnerConns: 8}, multiplex.DefaultResumePolicy(), "over-range-ack-client", nil,
	)
	defer worker.Close()

	writeFramedPayload(t, downW,
		multiplex.FrameMetadata{SessionStatus: multiplex.SessionStatusAck, Option: multiplex.OptionData},
		multiplex.EncodeAckForTest(multiplex.AckPayload{RxCount: 42, Hash: 1, HasHash: true}),
	)

	select {
	case <-worker.WaitClosed():
	case <-time.After(testTimeout(3 * time.Second)):
		t.Fatal("client worker must fail closed on over-range Ack")
	}
}

func TestServerWorkerDoesNotParkOnOverRangeAckOrUnknownStatus(t *testing.T) {
	defer multiplex.HsResetForTest()
	defer multiplex.LiveRegResetForTest()

	cases := []struct {
		name string
		send func(t *testing.T, w buf.Writer)
	}{
		{
			name: "over-range-ack",
			send: func(t *testing.T, w buf.Writer) {
				writeFramedPayload(t, w,
					multiplex.FrameMetadata{SessionStatus: multiplex.SessionStatusAck, Option: multiplex.OptionData},
					multiplex.EncodeAckForTest(multiplex.AckPayload{RxCount: 999, Hash: 1, HasHash: true}),
				)
			},
		},
		{
			name: "unknown-status",
			send: func(t *testing.T, w buf.Writer) {
				writeFramedPayload(t, w, multiplex.FrameMetadata{SessionID: 1, SessionStatus: multiplex.SessionStatus(0x7f)}, nil)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			multiplex.HsResetForTest()
			multiplex.LiveRegResetForTest()

			sw, upW, tok := startV2ServerWithSession(t)
			defer upW.Close()
			tc.send(t, upW)

			select {
			case <-sw.WaitClosed():
			case <-time.After(testTimeout(3 * time.Second)):
				t.Fatal("server worker did not fail closed")
			}
			if _, _, _, _, ok := multiplex.HsPeekForTest(tok); ok {
				t.Fatal("server worker must fail closed, not park on protocol/validation error")
			}
		})
	}
}
