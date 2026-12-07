package xdrive

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/xtls/xray-core/common/errors"
)

type ackReadResult struct {
	credit slotCredit
	err    error
}

func (r ackReadResult) advancesOrFails(seen int64) bool {
	return r.err == nil && r.credit.Seq > seen || isAuthError(r.err) || r.err == errDriveScope || r.err == errCredit
}

func (w *slotWriter) readDualCredit(ctx context.Context, last, seen int64, retry bool) (slotCredit, error) {
	return readACKAdvance(ctx, seen, retry, func(ctx context.Context, index int) (slotCredit, error) {
		id := w.table.Watermark
		if index == 1 {
			id = w.table.StandbyACK
		}
		return w.readCreditFile(ctx, id, last)
	})
}

func readACKAdvance(ctx context.Context, seen int64, retry bool, read func(context.Context, int) (slotCredit, error)) (slotCredit, error) {
	ctx, stop := context.WithCancel(ctx)
	var readers sync.WaitGroup
	defer func() {
		stop()
		readers.Wait()
	}()
	results := make(chan ackReadResult, 2)
	for index := range 2 {
		readers.Go(func() {
			for ctx.Err() == nil {
				credit, err := read(ctx, index)
				result := ackReadResult{credit, err}
				if !retry || result.advancesOrFails(seen) {
					results <- result
					return
				}
				if sleepContext(ctx, 100*time.Millisecond) != nil {
					return
				}
			}
		})
	}
	var idle ackReadResult
	for range 2 {
		select {
		case result := <-results:
			if !result.advancesOrFails(seen) {
				idle = result
				continue
			}
			// Use a newer result already available without waiting for a sibling.
			select {
			case other := <-results:
				if other.advancesOrFails(seen) && (other.err != nil || result.err == nil && other.credit.Seq > result.credit.Seq) {
					result = other
				}
			default:
			}
			return result.credit, result.err
		case <-ctx.Done():
			return slotCredit{Seq: -1}, ctx.Err()
		}
	}
	return idle.credit, idle.err
}

type ackFile struct {
	id, name string
	pending  int64 // -1 when no mutation has been issued or remains in flight.
	retired  bool
}

type ackWriteResult struct {
	index int
	seq   int64
	err   error
}

// ACKs are cumulative. Preserve per-file mutation order while allowing a new
// watermark to be sent on the other file before an earlier call completes.
func (r *slotReader) dualAckLoop(live context.Context, writerDone <-chan struct{}) {
	ctx, stop := context.WithCancel(context.WithValue(r.ctx, headKey{}, true))
	var writes sync.WaitGroup
	defer func() {
		stop()
		writes.Wait()
	}()
	tick := time.NewTicker(slotMediaAck)
	defer tick.Stop()
	open := true
	liveDone := live.Done()
	published := int64(-1)
	var lastWrite time.Time
	batch := max(int64(1), int64(len(r.table.Slots))/6)
	files := [2]ackFile{
		{id: r.table.Watermark, name: r.table.name + "/w", pending: -1},
		{id: r.table.StandbyACK, name: r.table.name + "/w2", pending: -1},
	}
	results := make(chan ackWriteResult, len(files))
	for ctx.Err() == nil {
		if context.Cause(live) == errSlotPeerEnd {
			return
		}
		if live.Err() != nil {
			open, liveDone = false, nil
		}
		highest := max(published, files[0].pending, files[1].pending)
		credit := *r.credit.Load()
		elapsed := time.Since(lastWrite)
		early := elapsed < slotMediaAck || credit.mediaSeq <= highest && elapsed < slotIdleAck
		if credit.Seq > highest && (!open || credit.Seq-highest >= batch || !early) {
			for index := range files {
				file := &files[index]
				if file.retired || file.pending >= 0 {
					continue
				}
				file.pending, lastWrite = credit.Seq, time.Now()
				id, name, seq := file.id, file.name, credit.Seq
				description, _ := json.Marshal(credit)
				writes.Go(func() {
					began := time.Now()
					errors.LogDebug(ctx, "xdrive dual ack start lane=", index, " seq=", seq, " at_ns=", began.UnixNano())
					err := r.store.writeFile(ctx, id, name, driveFile{Description: string(description)}, nil, nil, nil)
					errors.LogDebug(ctx, "xdrive dual ack finish lane=", index, " seq=", seq,
						" at_ns=", time.Now().UnixNano(), " elapsed_ns=", time.Since(began).Nanoseconds(), " ok=", err == nil)
					results <- ackWriteResult{index, seq, err}
				})
				break
			}
		}
		if !open && files[0].pending < 0 && files[1].pending < 0 {
			return
		}
		select {
		case result := <-results:
			file := &files[result.index]
			file.pending = -1
			if result.err != nil {
				file.retired = true // An ambiguous mutation must not be followed by another on this ID.
				if isAuthError(result.err) || result.err == errDriveScope || files[0].retired && files[1].retired {
					r.fail(errors.New("cannot publish Drive watermark").Base(result.err))
					return
				}
				continue
			}
			published, file.name = max(published, result.seq), ""
			if isClosedChan(writerDone) {
				r.markProgress()
			}
		case <-ctx.Done():
			return
		case <-liveDone:
		case <-tick.C:
		case <-r.ack.Wait():
		}
	}
}
