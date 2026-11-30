package xdrive

import (
	"bytes"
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
	id  string
	err error
}

type rawWindowJob struct {
	seq    int64
	name   string
	head   chan struct{}
	result chan rawWindowResult
	body   []byte // Published prefixes are immutable, including across retries.
	sent   int
}

// The ordered reader owns the ten-slot window and the transition to ACK. A
// look-ahead worker stops reading as soon as its own generation is complete.
func (s *rawStream) readWindow() {
	defer close(s.readDone)
	defer close(s.output)
	ctx, cancel := context.WithCancel(s.ctx)
	var reads sync.WaitGroup
	var receipts errgroup.Group
	receipts.SetLimit(rawSlots)
	defer receipts.Wait()
	defer reads.Wait()
	defer cancel()

	if !s.server && waitContext(ctx, s.started) != nil {
		return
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
		reads.Go(func() {
			result := s.readWindowSlot(ctx, j, &s.incoming[i])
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
		label := "data:" + strconv.FormatInt(seq, 10)
		if err := job.outputTo(ctx, s, len(job.body)); err != nil {
			return
		}
		s.markProgress()
		jobs[i] = start(seq + rawWindowReads)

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

func (s *rawStream) readWindowSlot(ctx context.Context, job *rawWindowJob, slot *rawSlot) rawWindowResult {
	ctx = traceDrive(ctx, job.name, "seq:"+strconv.FormatInt(job.seq, 10), "window_get")
	ctx = context.WithValue(ctx, mediaHeadKey{}, (<-chan struct{})(job.head))
	ctx = context.WithValue(ctx, spanRescueKey{}, func() bool { return isClosedChan(job.head) && !s.store.cooling() })
	read := new(mediaRead)
	var failingSince time.Time
	var reportedStale bool
	if slot.known() == "" {
		driveEvent(ctx, job.name, "seq:"+strconv.FormatInt(job.seq, 10), "window_wait_id")
		if err := waitContext(ctx, slot.ready); err != nil {
			return rawWindowResult{err: err}
		}
	}
	id := slot.id
	for ctx.Err() == nil {
		v := s.view.Load()
		if v.gone || v.ended {
			return rawWindowResult{err: errBankClosed}
		}

		f := v.at(job.name)
		if f.ID != "" && f.ID != id {
			return rawWindowResult{err: errDriveScope}
		}

		// Each slot has one sequential GET loop. An unsuccessful read goes
		// straight back through Drive admission, which owns quota backoff.
		complete, err := s.readWindowBlock(ctx, id, job, read)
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
		case complete:
			driveEvent(ctx, job.name, "data:"+strconv.FormatInt(job.seq, 10), "window_verified", " bytes=", len(job.body))
			return rawWindowResult{id: id}
		default:
			if job.sent == 0 {
				failingSince = time.Time{}
			} else if !failingSince.IsZero() && s.remaining(failingSince) <= 0 {
				return rawWindowResult{err: errors.New("Drive sequence disappeared during read: ", job.seq)}
			}
			if !reportedStale {
				driveEvent(ctx, job.name, "seq:"+strconv.FormatInt(job.seq, 10), "window_stale")
				reportedStale = true
			}
		}
	}
	return rawWindowResult{err: ctx.Err()}
}

func (j *rawWindowJob) outputTo(ctx context.Context, s *rawStream, end int) error {
	if err := sendUntil(ctx, s.output, j.body[j.sent:end:end], nil, s.closing); err != nil {
		if ctx.Err() != nil || !isClosedChan(s.closing) {
			return err
		}
	} else if j.sent == 0 {
		driveEvent(ctx, j.name, "data:"+strconv.FormatInt(j.seq, 10), "first_output", " bytes=", end)
	}
	j.sent = end
	return nil
}

// Only the ordered head streams a framed response. A retry must reproduce its
// delivered prefix before contributing a suffix; an incomplete GET never earns an ACK.
func (s *rawStream) readWindowBlock(ctx context.Context, id string, job *rawWindowJob, read *mediaRead) (bool, error) {
	var complete bool
	label := "data:" + strconv.FormatInt(job.seq, 10)
	prefix := rawMIME + "data-" + strconv.FormatInt(job.seq, 10) + "-"
	read.consume = func(resp *http.Response) error {
		typ := resp.Header.Get("Content-Type")
		length, current := strings.CutPrefix(typ, prefix)
		if !current {
			// The headers already rule out this generation. Do not wait for stale media.
			return nil
		}
		size, err := strconv.ParseInt(length, 10, 64)
		encoding := resp.Header.Get("Content-Encoding")
		if err != nil || size <= 0 || size > rawMaxFile || typ != rawMediaType(label, size) ||
			resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Range") != "" ||
			encoding != "" && encoding != "identity" || resp.ContentLength >= 0 && resp.ContentLength != size {
			return errDriveScope
		}
		if job.body == nil {
			job.body = make([]byte, size)
		} else if int64(len(job.body)) != size {
			return errDriveScope
		}
		if job.sent > 0 {
			replay := make([]byte, job.sent)
			if _, err := io.ReadFull(resp.Body, replay); err != nil {
				return err
			}
			if !bytes.Equal(replay, job.body[:job.sent]) {
				return errDriveScope
			}
		}
		for offset := job.sent; offset < len(job.body); {
			n, err := io.ReadAtLeast(resp.Body, job.body[offset:min(offset+(32<<10), len(job.body))], 1)
			if err != nil {
				return err
			}
			offset += n
			if offset < len(job.body) && resp.ContentLength == size && isClosedChan(job.head) {
				if err := job.outputTo(ctx, s, offset); err != nil {
					return err
				}
			}
		}
		var extra [1]byte
		if _, err := io.ReadFull(resp.Body, extra[:]); err != io.EOF {
			if err != nil {
				return err
			}
			return errDriveScope
		}
		complete = true
		return nil
	}
	_, err := s.store.request(context.WithValue(ctx, mediaReadKey{}, read), mediaLane, http.MethodGet, filesURL+"/"+id+"?alt=media&supportsAllDrives=true", "", nil, 0, nil)
	return complete, err
}
