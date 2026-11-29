package xdrive

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/signal"
	"golang.org/x/sync/errgroup"
)

const (
	rawProtocol     = "XDRVRAW1"
	rawAccepted     = rawProtocol + ":accepted"
	rawClosed       = rawProtocol + ":closed"
	rawMaxFile      = 2 << 20
	rawChunk        = 32 << 10
	rawMaxBank      = 4
	rawStallTimeout = time.Minute
)

var (
	errWriteStopped = errors.New("write stopped")
	driveIDPattern  = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)
)

func sendUntil[T any](ctx context.Context, dst chan<- T, value T, deadline, closing <-chan struct{}) error {
	if ctx.Err() == nil && !isClosedChan(deadline) && !isClosedChan(closing) {
		select {
		case dst <- value:
			return nil
		case <-ctx.Done():
		case <-deadline:
		case <-closing:
		}
	}
	if isClosedChan(closing) {
		return io.ErrClosedPipe
	}
	return cmp.Or[error](context.Cause(ctx), errWriteStopped)
}

func (c *Conn) markProgress() { c.progress.Store(new(time.Now())) }
func (c *Conn) failOn(err error) {
	if err != nil {
		c.fail(err)
	}
}

type rawView struct {
	files          map[string]Entry
	state          string
	draining, gone bool
	changed        chan struct{} // Closed when this snapshot is superseded.
}

func (v *rawView) at(name string) driveFile {
	if f := v.files[name].file; f != nil {
		return *f
	}
	return driveFile{}
}

type rawStream struct {
	*Conn
	store *driveStorage
	params
	session, annName, annID       string
	server                        bool
	owned                         [2 * rawMaxBank]string // Each creator records its ID before its worker exits.
	annReady, inputStop, lock     chan struct{}
	stopOnce                      sync.Once
	input, output                 chan []byte
	writeDone, readDone, pollDone chan struct{}
	wake                          *signal.Notifier
	view                          atomic.Pointer[rawView] // One folder-scoped snapshot covers both directions.
}

func newRawConn(ctx context.Context, store *driveStorage, p params, session, name, id string, initial []byte, release func()) *Conn {
	c := baseConn(ctx, release)
	s := &rawStream{
		Conn: c, store: store, params: p, session: session, annName: name, annID: id, server: id != "",
		annReady: make(chan struct{}), inputStop: make(chan struct{}), lock: make(chan struct{}, 1),
		input: make(chan []byte), output: make(chan []byte, 2), writeDone: make(chan struct{}), readDone: make(chan struct{}), pollDone: make(chan struct{}),
		wake: signal.NewNotifier(),
	}
	s.view.Store(&rawView{changed: make(chan struct{})})
	c.reader, c.writer = s, s
	if s.server {
		close(s.annReady)
	}
	if len(initial) > 0 {
		s.output <- initial
	}
	go s.poll()
	go s.write()
	go s.read()
	return c
}

func (s *rawStream) stopWriting()           { s.stopOnce.Do(func() { close(s.inputStop) }) }
func (s *rawStream) chunks() <-chan []byte  { return s.output }
func (s *rawStream) wait()                  { <-s.readDone }
func (s *rawStream) Err() error             { return cmp.Or(context.Cause(s.ctx), io.EOF) }
func (s *rawStream) removed(driveFile) bool { return !s.server && s.view.Load().gone }
func (s *rawStream) Wake()                  { s.wake.Signal() }
func (s *rawStream) remaining(t time.Time) time.Duration {
	return max(rawStallTimeout, s.sessionTTL) - max(0, s.store.sinceCooldown(t))
}

func (s *rawStream) poll() {
	defer close(s.pollDone)
	if waitContext(s.ctx, s.annReady) != nil {
		return
	}
	for delay := driveRequestSpacing; s.ctx.Err() == nil; {
		entries, err := s.store.lookup(s.ctx, sessionPrefix(s.session), true, s.annName)
		if err != nil {
			s.fail(err)
			return
		}
		v := &rawView{files: entries, changed: make(chan struct{})}
		ann := entries[flatten(s.annName)].file
		if ann == nil { // Verify an absent listing directly before reporting EOF.
			f, err := s.store.readFile(s.ctx, s.annID, "id,name,trashed,description,properties")
			if err != nil && err != errNotFound {
				s.fail(err)
				return
			}
			v.gone = err == errNotFound || f.Trashed
			ann = &f
		}
		if !v.gone && (ann.ID != s.annID || ann.Name != flatten(s.annName)) {
			s.fail(errDriveScope)
			return
		}
		v.state, v.draining = ann.Description, ann.Properties["xdriveClosing"] == "1"
		close(s.view.Swap(v).changed)
		if v.gone {
			s.stopWriting()
			return
		}
		if !s.server && v.draining {
			s.stopWriting()
		}
		select {
		case <-s.ctx.Done():
			return
		case <-s.wake.Wait():
			delay = driveRequestSpacing
		case <-time.After(s.store.cadence(delay)):
			delay = min(2*delay, 2*time.Second)
		}
	}
}

func rawName(session string, up bool, i int) string {
	prefix := downlinkPrefix(session)
	if up {
		prefix = uplinkPrefix(session)
	}
	return prefix + "/s" + strconv.Itoa(i)
}
func receipt(n int64) string { return "read:" + strconv.FormatInt(n, 10) }

func (s *rawStream) writeUntil(p []byte, deadline, _ <-chan struct{}) (int, error) {
	if err := sendUntil(s.ctx, s.lock, struct{}{}, deadline, s.inputStop); err != nil {
		return 0, err
	}
	defer func() { <-s.lock }()
	n := 0
	for chunk := range slices.Chunk(p, min(s.segmentBytes, 64<<10)) {
		if err := sendUntil(s.ctx, s.input, bytes.Clone(chunk), deadline, s.inputStop); err != nil {
			return n, err
		}
		n += len(chunk)
	}
	return n, nil
}

type outstanding struct {
	id, name, ack string
	done          chan struct{}
}

func (s *rawStream) write() {
	defer close(s.writeDone)
	g, ctx := errgroup.WithContext(s.ctx)
	defer func() { s.failOn(g.Wait()) }()
	tick := time.NewTicker(s.flushInterval)
	defer tick.Stop()
	var buf bytes.Buffer
	bank := make(map[int]*outstanding, s.concurrency)
	var seq int64
	if !s.server {
		body := []byte{}
		select {
		case body = <-s.input:
		case <-s.inputStop:
		case <-ctx.Done():
			return
		case <-time.After(250 * time.Millisecond):
		}
		hello := rawProtocol + "/" + strconv.Itoa(s.concurrency)
		id, err := s.store.commitFile(ctx, "", driveFile{Name: s.annName, Description: hello}, body, func(f driveFile) bool { return f.Description == rawAccepted })
		if err != nil {
			s.fail(err)
			return
		}
		s.annID = id
		close(s.annReady)
	}
	stop := s.inputStop
	last := time.Now()
	for ctx.Err() == nil {
		var input chan []byte
		if stop != nil && buf.Len() < s.segmentBytes {
			input = s.input
		}
		select {
		case <-ctx.Done():
			return
		case <-stop:
			stop = nil
		case b := <-input:
			buf.Write(b)
			continue
		case <-tick.C:
		}
		v := s.view.Load()
		for i, p := range bank {
			f := v.at(p.name)
			if isClosedChan(p.done) && f.ID == p.id && f.Description == p.ack {
				delete(bank, i)
				last = time.Now()
				s.markProgress()
			}
		}
		if v.gone {
			if buf.Len() != 0 || len(bank) != 0 {
				s.fail(io.ErrClosedPipe)
			}
			return
		}
		if buf.Len() == 0 && len(bank) == 0 {
			if stop != nil {
				last = time.Now()
				continue
			}
			if s.server {
				return
			}
			if v.state == rawAccepted || v.state == rawClosed {
				s.failOn(s.store.writeFile(ctx, s.annID, driveFile{Description: rawClosed}, nil, s.removed))
				s.Wake()
				return
			}
		}
		if s.remaining(last) <= 0 {
			s.fail(errors.New("timed out waiting for Drive file or receipt"))
			return
		}
		i := int(seq % int64(s.concurrency))
		if buf.Len() == 0 || bank[i] != nil {
			continue
		}
		name := rawName(s.session, !s.server, i)
		key := flatten(name)
		id := v.at(key).ID
		create := ""
		if s.server {
			id = s.owned[s.concurrency+i]
			if id == "" {
				create = name
			}
		} else if id == "" {
			continue
		}
		p := &outstanding{id, key, receipt(seq), make(chan struct{})}
		bank[i] = p
		data := bytes.Clone(buf.Next(min(buf.Len(), s.segmentBytes)))
		meta := driveFile{Name: create, Description: strconv.FormatInt(seq, 10)}
		seq++
		g.Go(func() error {
			defer close(p.done)
			var err error
			p.id, err = s.store.commitFile(ctx, id, meta, data, func(f driveFile) bool { return f.Description == p.ack })
			if create != "" {
				s.owned[s.concurrency+i] = p.id
			}
			s.Wake()
			return err
		})
	}
}

func (s *rawStream) Close() error {
	<-s.writeDone
	if s.server && s.ctx.Err() == nil {
		v := s.view.Load()
		if v.state != rawClosed {
			s.failOn(s.store.writeFile(s.ctx, s.annID, driveFile{Properties: map[string]string{"xdriveClosing": "1"}}, nil, nil))
			s.Wake()
		}
	}
	<-s.readDone
	err := context.Cause(s.ctx)
	s.fail(nil)
	<-s.pollDone
	if s.server {
		ctx, cancel := context.WithTimeout(context.Background(), driveReconnectGrace)
		defer cancel()
		for _, id := range s.owned {
			if id != "" {
				if cleanup := s.store.deleteID(ctx, id); cleanup != nil {
					return cmp.Or(err, cleanup)
				}
			}
		}
		if err != nil {
			if cleanup := s.store.Delete(ctx, sessionPrefix(s.session)); cleanup != nil {
				return err
			}
		}
		return cmp.Or(err, s.store.deleteID(ctx, s.annID)) // Announcement last.
	}
	return err
}

type rawRead struct {
	file driveFile
	seq  int64
	data chan []byte
	head chan struct{}
	err  error
}

func (s *rawStream) read() {
	defer close(s.readDone)
	defer close(s.output)
	ctx, cancel := context.WithCancel(s.ctx)
	var reads sync.WaitGroup
	defer reads.Wait()
	var clears errgroup.Group
	clears.SetLimit(s.concurrency)
	defer clears.Wait()
	defer cancel()
	jobs := make(chan *rawRead, s.concurrency-1)
	reads.Go(func() {
		defer close(jobs)
		for n := int64(0); ctx.Err() == nil; n++ {
			i := int(n % int64(s.concurrency))
			name := rawName(s.session, s.server, i)
			key := flatten(name)
			if s.server && n < int64(s.concurrency) {
				id, err := s.store.commitFile(ctx, "", driveFile{Name: name, Description: "available"}, []byte{}, func(f driveFile) bool { return f.Description != "" })
				s.owned[i] = id
				if err != nil {
					s.fail(err)
					return
				}
				s.Wake()
			}
			for {
				v := s.view.Load()
				f := v.at(key)
				if v.gone || s.server && v.state == rawClosed {
					return
				}
				if f.Description == strconv.FormatInt(n, 10) && f.ID != "" {
					if s.server && f.ID != s.owned[i] {
						s.fail(errDriveScope)
						return
					}
					j := &rawRead{file: f, seq: n, data: make(chan []byte, rawMaxFile/rawChunk+1), head: make(chan struct{})}
					if sendUntil(ctx, jobs, j, nil, nil) != nil {
						return
					}
					reads.Go(func() {
						defer close(j.data)
						j.err = s.store.readRaw(ctx, f, j.head, func(b []byte) error { return sendUntil(ctx, j.data, b, nil, nil) })
					})
					break
				}
				if waitContext(ctx, v.changed) != nil {
					return
				}
			}
		}
	})
	for j := range jobs {
		close(j.head)
		for b := range j.data {
			if sendUntil(ctx, s.output, b, nil, s.closing) != nil && ctx.Err() != nil {
				return
			}
			if isClosedChan(s.closing) {
				s.markProgress()
			}
		}
		if j.err != nil {
			s.fail(j.err)
			return
		}
		clears.Go(func() error {
			covered := func(f driveFile) bool {
				if f.Description == "" {
					return s.removed(f)
				}
				n, err := strconv.ParseInt(strings.TrimPrefix(f.Description, "read:"), 10, 64)
				return err == nil && n > j.seq && (n-j.seq)%int64(s.concurrency) == 0
			}
			err := s.store.writeFile(s.ctx, j.file.ID, driveFile{Description: receipt(j.seq)}, []byte{}, covered)
			s.failOn(err)
			s.Wake()
			return err
		})
	}
}

func (s *driveStorage) readRaw(ctx context.Context, f driveFile, head <-chan struct{}, emit func([]byte) error) error {
	size := f.Size
	if size == 0 && strings.HasPrefix(f.Description, rawProtocol+"/") {
		return nil
	}
	if size <= 0 || size > rawMaxFile || !driveIDPattern.MatchString(f.ID) || !driveIDPattern.MatchString(f.Revision) {
		return errDriveScope
	}
	target := filesURL + "/" + f.ID + "/revisions/" + f.Revision + "?alt=media" // Keep every range on this revision.
	ctx = context.WithValue(ctx, mediaHeadKey{}, head)
	ctx = context.WithValue(ctx, spanRescueKey{}, func() bool { return (head == nil || isClosedChan(head)) && !s.cooling() })
	var read mediaRead
	var pos int64
	get := func(ctx context.Context, read *mediaRead, pos *int64, end int64, out func([]byte) error) error {
		start := *pos
		read.size = int(end - start)
		read.byteRange = ""
		if start != 0 || end != size {
			read.byteRange = fmt.Sprintf("bytes=%d-%d", start, end-1)
		}
		read.consume = func(resp *http.Response) error {
			full := resp.StatusCode == http.StatusOK
			if full {
				if resp.ContentLength >= 0 && resp.ContentLength != size {
					return errDriveRange
				}
				if _, err := io.CopyN(io.Discard, resp.Body, start); err != nil {
					return err
				}
			} else if resp.StatusCode != http.StatusPartialContent || resp.Header.Get("Content-Range") != fmt.Sprintf("bytes %d-%d/%d", start, end-1, size) {
				return errDriveRange
			}
			for *pos < end {
				b := make([]byte, min(int64(rawChunk), end-*pos))
				if _, err := io.ReadFull(resp.Body, b); err != nil {
					return err
				}
				if *pos+int64(len(b)) == end && (!full || end == size) {
					var extra [1]byte
					if _, err := io.ReadFull(resp.Body, extra[:]); err != io.EOF {
						return cmp.Or[error](err, errDriveRange)
					}
				}
				if err := out(b); err != nil {
					return err
				}
				*pos += int64(len(b))
			}
			return nil
		}
		_, err := s.request(context.WithValue(ctx, mediaReadKey{}, read), mediaLane, http.MethodGet, target, "", nil, 0, nil)
		return err
	}
	if err := get(ctx, &read, &pos, size, emit); err == nil || isAuthError(err) || ctx.Err() != nil {
		return err
	}
	resume := func(ctx context.Context, from, end int64, read mediaRead, out func([]byte) error) error {
		for attempt := 1; ; attempt++ {
			err := get(ctx, &read, &from, end, out)
			if err == nil || isAuthError(err) || attempt == driveMaxAttempts || ctx.Err() != nil {
				return err
			}
			if sleepContext(ctx, driveInitialBackoff) != nil {
				return ctx.Err()
			}
		}
	}
	if size-pos <= 256<<10 {
		return resume(ctx, pos, size, read, emit)
	}
	mid := pos + (size-pos)/2
	var tail [][]byte
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		return resume(ctx, mid, size, read, func(b []byte) error {
			tail = append(tail, b)
			return nil
		})
	})
	g.Go(func() error { return resume(ctx, pos, mid, read, emit) })
	if err := g.Wait(); err != nil {
		return err
	}
	for _, b := range tail {
		if err := emit(b); err != nil {
			return err
		}
	}
	return nil
}
