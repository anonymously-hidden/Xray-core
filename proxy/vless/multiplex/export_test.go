package multiplex

import (
	"context"

	"github.com/xtls/xray-core/common/buf"
)

var (
	DecodeResumeForTest             = decodeResume
	DecodeAckForTest                = decodeAck
	EncodeResumeForTest             = encodeResume
	EncodeAckForTest                = encodeAck
	ValidateRebindForTest           = validateRebind
	HalfOpenTrippedForTest          = halfOpenTripped
	CountedFrameForTest             = countedFrame
	ParseMetaPrefixForTest          = parseMetaPrefix
	NewGateForTest                  = newCarrierGate
	GateSuspendForTest              = (*carrierGate).setSuspended
	GateSwapTargetForTest           = (*carrierGate).swapTarget
	GateAckForTest                  = (*carrierGate).ack
	GateFlushSinceForTest           = (*carrierGate).flushSince
	GateFlushSinceEpochForTest      = (*carrierGate).flushSinceEpoch
	GateAckAndUnsuspendForTest      = (*carrierGate).ackAndUnsuspend
	GateSwapDoneForTest             = (*carrierGate).swapDone
	GateIsSuspendedForTest          = (*carrierGate).isSuspended
	GateWriteAckForTest             = (*carrierGate).writeAck
	GateUnackedAgeForTest           = (*carrierGate).unackedAge
	RxAdmitForTest                  = (*rxState).admit
	RxSealForTest                   = (*rxState).seal
	RxNewGenerationForTest          = (*rxState).newGeneration
	BanV2ForTest                    = banV2
	IsV2BannedForTest               = isV2Banned
	RecordV2FailForTest             = recordV2Fail
	ClearV2FailsForTest             = clearV2Fails
	V2BanKeyForTest                 = v2BanKey
	ShouldFallbackV1ForTest         = shouldFallbackV1
	NewResumableClientWorkerForTest = newResumableClientWorker
)

type RxStateForTest = rxState

func NewRxStateForTest() *RxStateForTest { return &RxStateForTest{} }

func GateVerifyRxHashForTest(g *carrierGate, rx, h uint64) (bool, bool) {
	ok, drift, _ := g.verifyRxHash(rx, h)
	return ok, drift
}

func GateHashStateForTest(g *carrierGate) (tipSeq, tip, baseSeq, base uint64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.hashTipSeq, g.hashTip, g.hashBaseSeq, g.hashBase
}

func GateTargetEpochForTest(g *carrierGate) uint64 { return g.targetEpoch.Load() }

func GateFramesCapForTest(g *carrierGate) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return cap(g.frames)
}

func HsResetForTest() {
	hsMu.Lock()
	defer hsMu.Unlock()
	hsEntries = make(map[[16]byte]*suspendedWorker)
	traceReset()
}

func HsLenForTest() int {
	hsMu.Lock()
	defer hsMu.Unlock()
	return len(hsEntries)
}

func HsPutForTest(token [16]byte, tx, rx, epoch uint64, user string) {
	hsPut(token, &suspendedWorker{tx: tx, rx: rx, epoch: epoch, user: user})
}

func HsPeekForTest(token [16]byte) (tx, rx, epoch uint64, user string, ok bool) {
	e, ok := hsPeek(token)
	if !ok {
		return 0, 0, 0, "", false
	}
	return e.tx, e.rx, e.epoch, e.user, true
}

func HsTakeForTest(token [16]byte) (tx, rx, epoch uint64, user string, ok bool) {
	e, ok := hsTake(token)
	if !ok {
		return 0, 0, 0, "", false
	}
	return e.tx, e.rx, e.epoch, e.user, true
}

func HsAdoptForTest(token [16]byte, rp ResumePayload, user string) (tx, rx, epoch uint64, entryUser string, found bool, err error) {
	e, found, err := hsAdopt(token, func(sw *suspendedWorker) error {
		return validateRebind(sw.tx, sw.epoch, sw.user, rp, user)
	})
	if err != nil || !found {
		return 0, 0, 0, "", found, err
	}
	return e.tx, e.rx, e.epoch, e.user, true, nil
}

func HsPutBackForTest(token [16]byte, tx, rx, epoch uint64, user string) {
	hsPutBack(token, &suspendedWorker{tx: tx, rx: rx, epoch: epoch, user: user})
}

func ReadFullPayloadForTest(r buf.Reader) (buf.MultiBuffer, error) {
	return readFullPayload(&buf.BufferedReader{Reader: r})
}

func LiveRegResetForTest() {
	liveRegMu.Lock()
	defer liveRegMu.Unlock()
	liveReg = make(map[[16]byte]liveEntry)
}

func PoolWorkersForTest(p *Pool) []*ClientWorker {
	p.access.Lock()
	defer p.access.Unlock()
	out := make([]*ClientWorker, len(p.workers))
	copy(out, p.workers)
	return out
}

func WorkerRxValueForTest(w *ClientWorker) uint64   { return w.rx.Value() }
func WorkerRxGenForTest(w *ClientWorker) uint64     { return w.rx.generation() }
func WorkerBumpRxGenForTest(w *ClientWorker) uint64 { return w.rx.newGeneration() }

func WorkerRunClientV2ForTest(w *ClientWorker, physCtx context.Context, gen uint64, r buf.Reader) {
	w.carrier.runClientV2(physCtx, gen, r)
}
