package xdrive

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/xtls/xray-core/common/errors"
	"golang.org/x/sync/errgroup"
)

const rawWindowReads = 10

type rawWindowResult struct {
	id   string
	data []byte
	err  error
}

type rawWindowJob struct {
	seq    int64
	name   string
	head   chan struct{}
	result chan rawWindowResult
}

// The ordered reader owns the ten-slot window and the transition to ACK. A
// look-ahead worker stops reading as soon as its own generation is complete.
func (s *rawStream) readWindow(first *driveFile) {
	defer close(s.readDone)
	defer close(s.output)
	ctx, cancel := context.WithCancel(s.ctx)
	var reads sync.WaitGroup
	var receipts errgroup.Group
	receipts.SetLimit(rawSlots)
	defer receipts.Wait()
	defer reads.Wait()
	defer cancel()

	var known [rawSlots]string
	if first != nil {
		known[0] = first.ID
	}
	verified := make(chan int64, rawWindowReads)
	frontier := int64(-1)
	watch := time.NewTicker(time.Second)
	defer watch.Stop()
	var jobs [rawWindowReads]*rawWindowJob
	start := func(seq int64) *rawWindowJob {
		i := int(seq % rawSlots)
		j := &rawWindowJob{
			seq: seq, name: flatten(rawName(s.session, s.server, i)),
			head: make(chan struct{}), result: make(chan rawWindowResult, 1),
		}
		id := known[i]
		reads.Go(func() {
			result := s.readWindowSlot(ctx, j, i, id)
			if result.err == nil {
				select {
				case verified <- j.seq:
				case <-ctx.Done():
				}
			}
			j.result <- result
		})
		return j
	}
	for i := range jobs {
		jobs[i] = start(int64(i))
	}
	for seq := int64(0); ctx.Err() == nil; seq++ {
		i := seq % rawWindowReads
		job := jobs[i]
		close(job.head)
		result, err := s.waitWindowHead(ctx, job, verified, &frontier, watch.C)
		if err != nil {
			if err != errBankClosed && ctx.Err() == nil {
				s.fail(err)
			}
			return
		}
		known[seq%rawSlots] = result.id
		label := "data:" + strconv.FormatInt(seq, 10)
		if err := sendUntil(ctx, s.output, result.data, nil, s.closing); err != nil && ctx.Err() != nil {
			return
		}
		s.markProgress()
		driveEvent(ctx, job.name, label, "first_output", " bytes=", len(result.data))

		id, name, generation := result.id, job.name, seq
		receipts.Go(func() error {
			started := time.Now()
			driveEvent(s.ctx, name, label, "receipt_start")
			covered := func(f driveFile) bool {
				if f.Description == "" {
					return s.view.Load().gone
				}
				kind, n, _ := strings.Cut(f.Description, ":")
				seq, err := strconv.ParseInt(n, 10, 64)
				return (kind == "data" || kind == "read") && err == nil && seq > generation && (seq-generation)%rawSlots == 0
			}
			err := s.store.writeFile(traceDrive(s.ctx, name, label, "receipt"), id, driveFile{Description: receipt(generation)}, padding(), covered)
			driveEvent(s.ctx, name, label, "receipt_done", " elapsed=", time.Since(started), " ok=", err == nil)
			s.failOn(err)
			return err
		})
		jobs[i] = start(seq + rawWindowReads)
	}
}

func (s *rawStream) waitWindowHead(ctx context.Context, job *rawWindowJob, verified <-chan int64, frontier *int64, watch <-chan time.Time) (rawWindowResult, error) {
	var gapSince time.Time
	for {
		if gapSince.IsZero() && *frontier > job.seq {
			gapSince = time.Now()
			driveEvent(ctx, job.name, "seq:"+strconv.FormatInt(job.seq, 10), "window_head_gap", " verified_ahead=", *frontier-job.seq)
		}
		view := s.view.Load()
		if view.gone || view.ended {
			return rawWindowResult{}, errBankClosed
		}
		select {
		case <-ctx.Done():
			return rawWindowResult{}, ctx.Err()
		case <-view.changed:
		case seq := <-verified:
			*frontier = max(*frontier, seq)
		case <-watch:
			if !gapSince.IsZero() && s.remaining(gapSince) <= 0 {
				return rawWindowResult{}, errors.New("timed out waiting for Drive sequence ", job.seq, " before verified sequence ", *frontier)
			}
		case result := <-job.result:
			if result.err != nil {
				return result, result.err
			}
			view = s.view.Load()
			if view.gone || view.ended {
				return result, errBankClosed
			}
			if f := view.at(job.name); f.ID != "" && f.ID != result.id {
				return result, errDriveScope
			}
			return result, nil
		}
	}
}

func (s *rawStream) readWindowSlot(ctx context.Context, job *rawWindowJob, index int, id string) rawWindowResult {
	ctx = traceDrive(ctx, job.name, "seq:"+strconv.FormatInt(job.seq, 10), "window_get")
	ctx = context.WithValue(ctx, mediaHeadKey{}, (<-chan struct{})(job.head))
	ctx = context.WithValue(ctx, spanRescueKey{}, func() bool { return isClosedChan(job.head) && !s.store.cooling() })
	read := new(mediaRead)
	var failingSince time.Time
	var reportedID, reportedStale bool
	for ctx.Err() == nil {
		v := s.view.Load()
		if v.gone || v.ended {
			return rawWindowResult{err: errBankClosed}
		}

		f := v.at(job.name)
		if f.ID != "" && id != "" && f.ID != id {
			return rawWindowResult{err: errDriveScope}
		}
		if id == "" {
			if s.server {
				id = f.ID
			} else if owned := s.remoteOwned[index].Load(); owned != nil {
				id = *owned
				if f.ID != "" && f.ID != id {
					return rawWindowResult{err: errDriveScope}
				}
			}
			if id != "" && !driveIDPattern.MatchString(id) {
				return rawWindowResult{err: errDriveScope}
			}
		}

		if id == "" {
			if !reportedID {
				driveEvent(ctx, job.name, "seq:"+strconv.FormatInt(job.seq, 10), "window_wait_id")
				reportedID = true
			}
			if s.server {
				if waitContext(ctx, v.changed) != nil {
					break
				}
			} else if sleepContext(ctx, rawTick) != nil {
				break
			}
			continue
		}

		// Each slot has one sequential GET loop. An unsuccessful read goes
		// straight back through Drive admission, which owns quota backoff.
		b, err := s.store.readWindowBlock(ctx, id, job.seq, read)
		switch {
		case err == errDriveScope || isAuthError(err):
			return rawWindowResult{err: err}
		case err != nil:
			if failingSince.IsZero() {
				failingSince = time.Now()
			}
			if isClosedChan(job.head) && s.remaining(failingSince) <= 0 {
				return rawWindowResult{err: errors.New("timed out reading Drive sequence ", job.seq).Base(err)}
			}
			// Back off only after an actual failure. A successful stale
			// response goes directly to the next request.
			if sleepContext(ctx, driveInitialBackoff) != nil {
				return rawWindowResult{err: ctx.Err()}
			}
		case b != nil:
			driveEvent(ctx, job.name, "data:"+strconv.FormatInt(job.seq, 10), "window_verified", " bytes=", len(b))
			return rawWindowResult{id: id, data: b}
		default:
			failingSince = time.Time{}
			if !reportedStale {
				driveEvent(ctx, job.name, "seq:"+strconv.FormatInt(job.seq, 10), "window_stale")
				reportedStale = true
			}
		}
	}
	return rawWindowResult{err: ctx.Err()}
}

// A single response supplies the expected sequence tag, size and complete body.
// A failed body is discarded in full before retry, so nothing escapes twice.
func (s *driveStorage) readWindowBlock(ctx context.Context, id string, seq int64, read *mediaRead) ([]byte, error) {
	var data []byte
	label := "data:" + strconv.FormatInt(seq, 10)
	prefix := rawMIME + "data-" + strconv.FormatInt(seq, 10) + "-"
	read.consume = func(resp *http.Response) error {
		typ := resp.Header.Get("Content-Type")
		length, current := strings.CutPrefix(typ, prefix)
		if !current {
			// Keep a connection reusable for the small initialized/ACK body.
			io.CopyN(io.Discard, resp.Body, 1001)
			return nil
		}
		size, err := strconv.ParseInt(length, 10, 64)
		encoding := resp.Header.Get("Content-Encoding")
		if err != nil || size <= 0 || size > rawMaxFile || typ != rawMediaType(label, size) ||
			resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Range") != "" ||
			encoding != "" && encoding != "identity" || resp.ContentLength >= 0 && resp.ContentLength != size {
			return errDriveScope
		}
		b, err := readAdapterBody(resp.Body, size)
		if err != nil {
			return err
		}
		if int64(len(b)) != size {
			return io.ErrUnexpectedEOF
		}
		data = b
		return nil
	}
	_, err := s.request(context.WithValue(ctx, mediaReadKey{}, read), mediaLane, http.MethodGet, filesURL+"/"+id+"?alt=media&supportsAllDrives=true", "", nil, 0, nil)
	if err != nil {
		return nil, err
	}
	return data, nil
}
