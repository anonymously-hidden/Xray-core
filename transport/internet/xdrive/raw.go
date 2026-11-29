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
	rawMIME         = "application/x-xdrive-"
	rawPeekLimit    = 64 << 10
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

func (s *rawStream) slot(v *rawView, key string, i int) driveFile {
	f := v.at(key)
	if s.server {
		own := s.owned[i].Load()
		if own == nil {
			return driveFile{}
		}
		if f.ID != "" && f.ID != *own {
			s.fail(errDriveScope)
			return driveFile{}
		}
		f.ID = *own
	}
	return f
}

type rawStream struct {
	*Conn
	store *driveStorage
	params
	session, annName, annID       string
	server                        bool
	owned                         [2 * rawMaxBank]atomic.Pointer[string]
	active                        atomic.Int64 // Local activity enables a bounded lookahead on the ordered slot.
	annReady, inputStop, lock     chan struct{}
	stopOnce                      sync.Once
	input, output                 chan []byte
	writeDone, readDone, pollDone chan struct{}
	wake, hint                    *signal.Notifier
	view                          atomic.Pointer[rawView] // One folder-scoped snapshot covers both directions.
}

func newRawConn(ctx context.Context, store *driveStorage, p params, session, name, id string, initial []byte, release func()) *Conn {
	c := baseConn(ctx, release)
	s := &rawStream{
		Conn: c, store: store, params: p, session: session, annName: name, annID: id, server: id != "",
		annReady: make(chan struct{}), inputStop: make(chan struct{}), lock: make(chan struct{}, 1),
		input: make(chan []byte), output: make(chan []byte, 2), writeDone: make(chan struct{}), readDone: make(chan struct{}), pollDone: make(chan struct{}),
		wake: signal.NewNotifier(), hint: signal.NewNotifier(),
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
func (s *rawStream) Wake() {
	s.active.Store(time.Now().Add(max(s.eagerWindow, 4*time.Second)).UnixNano())
	s.hint.Signal()
}

func (s *rawStream) remaining(t time.Time) time.Duration {
	return max(rawStallTimeout, s.sessionTTL) - max(0, s.store.sinceCooldown(t))
}

func (s *rawStream) poll() {
	defer close(s.pollDone)
	if waitContext(s.ctx, s.annReady) != nil {
		return
	}
	var prep sync.WaitGroup
	if s.server {
		for direction := range 2 {
			prep.Go(func() {
				for i := range s.concurrency {
					name := rawName(s.session, direction == 0, i)
					id, err := s.store.commitFile(s.ctx, "", driveFile{Name: name, Description: "available"}, nil, func(f driveFile) bool { return f.Description != "" })
					if err != nil {
						s.fail(err)
						return
					}
					s.owned[direction*s.concurrency+i].Store(&id)
					s.wake.Signal()
				}
			})
		}
	}
	defer prep.Wait()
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
			if buf.Len() != 0 || stop == nil {
				s.wake.Signal()
			}
			continue
		}
		key := flatten(rawName(s.session, !s.server, i))
		id := s.slot(v, key, s.concurrency+i).ID
		if id == "" {
			s.wake.Signal()
			continue
		}
		p := &outstanding{id, key, receipt(seq), make(chan struct{})}
		bank[i] = p
		data := bytes.Clone(buf.Next(min(buf.Len(), s.segmentBytes)))
		label := strconv.FormatInt(seq, 10)
		meta := driveFile{Description: label, MimeType: rawMIME + label}
		seq++
		g.Go(func() error {
			defer close(p.done)
			err := s.store.writeFile(ctx, id, meta, data, func(f driveFile) bool { return f.Description == p.ack })
			s.Wake()
			if len(data) > rawPeekLimit {
				s.wake.Signal()
			}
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
		for i := range s.owned {
			if id := s.owned[i].Load(); id != nil {
				if cleanup := s.store.deleteID(ctx, *id); cleanup != nil {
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
			key := flatten(rawName(s.session, s.server, i))
			label := strconv.FormatInt(n, 10)
			for ctx.Err() == nil {
				v := s.view.Load()
				f := s.slot(v, key, i)
				if v.gone || s.server && v.state == rawClosed {
					return
				}
				var early []byte
				if f.ID != "" && f.Description != label && time.Now().UnixNano() < s.active.Load() && !s.store.cooling() {
					start := time.Now()
					early, f.Size = s.store.peek(ctx, f.ID, label)
					if len(early) == 0 {
						sleepContext(ctx, 350*time.Millisecond-time.Since(start))
						continue
					}
				}
				if f.ID != "" && (f.Description == label || len(early) > 0) {
					j := &rawRead{file: f, seq: n, data: make(chan []byte, rawMaxFile/rawChunk+1), head: make(chan struct{})}
					if sendUntil(ctx, jobs, j, nil, nil) != nil {
						return
					}
					reads.Go(func() {
						defer close(j.data)
						j.err = s.readPublication(ctx, j, key, label, early)
					})
					break
				}
				select {
				case <-ctx.Done():
					return
				case <-v.changed:
				case <-s.hint.Wait():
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
			if j.file.Size > rawPeekLimit {
				s.wake.Signal()
			}
			return err
		})
	}
}

func (s *rawStream) readPublication(ctx context.Context, j *rawRead, key, label string, prefix []byte) error {
	f := j.file
	offset := int64(len(prefix))
	if offset > 0 {
		j.data <- prefix // The ordered reader can deliver this while metadata catches up.
		if offset == f.Size {
			return nil
		}
		s.wake.Signal()
		for {
			v := s.view.Load()
			current := v.at(key)
			if current.Description == label {
				if current.ID != f.ID || current.Size != f.Size || current.MimeType != rawMIME+label {
					return errDriveScope
				}
				f = current
				break
			}
			if v.gone || s.server && v.state == rawClosed {
				return io.ErrUnexpectedEOF
			}
			if err := waitContext(ctx, v.changed); err != nil {
				return err
			}
		}
	}
	return s.store.readRaw(ctx, f, offset, j.head, func(b []byte) error { return sendUntil(ctx, j.data, b, nil, nil) })
}

// A hit identifies the publication and its total size on the same response as the bytes.
func (s *driveStorage) peek(ctx context.Context, id, label string) (data []byte, total int64) {
	if !driveIDPattern.MatchString(id) {
		return nil, 0
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	r := mediaRead{size: rawPeekLimit, byteRange: "bytes=0-65535", consume: func(resp *http.Response) error {
		if resp.Header.Get("Content-Type") != rawMIME+label {
			return nil
		}
		span := resp.Header.Get("Content-Range")
		size := resp.ContentLength
		var body io.Reader = resp.Body
		switch resp.StatusCode {
		case http.StatusPartialContent:
			_, declared, _ := strings.Cut(span, "/")
			size, _ = strconv.ParseInt(declared, 10, 64)
			n := min(size, int64(rawPeekLimit))
			if size <= 0 || size > rawMaxFile || span != fmt.Sprintf("bytes 0-%d/%d", n-1, size) || resp.ContentLength >= 0 && resp.ContentLength != n {
				return nil
			}
		case http.StatusOK:
			if span != "" || size <= 0 || size > rawMaxFile {
				return nil
			}
			if size > rawPeekLimit {
				body = io.LimitReader(body, rawPeekLimit)
			} // Range ignored.
		default:
			return nil
		}
		n := min(size, int64(rawPeekLimit))
		if b, err := readAdapterBody(body, n); err == nil && int64(len(b)) == n {
			data, total = b, size
		}
		return nil
	}}
	s.request(context.WithValue(ctx, mediaReadKey{}, &r), mediaLane, http.MethodGet, filesURL+"/"+id+"?alt=media&supportsAllDrives=true", "", nil, 0, nil)
	return data, total
}

type rawBuffer []byte

func (b *rawBuffer) collect(p []byte) error {
	*b = append(*b, p...)
	return nil
}

func (s *driveStorage) readRaw(ctx context.Context, f driveFile, pos int64, head <-chan struct{}, emit func([]byte) error) error {
	size := f.Size
	if size == 0 && strings.HasPrefix(f.Description, rawProtocol+"/") {
		return nil
	}
	if size <= 0 || size > rawMaxFile || pos < 0 || pos >= size || !driveIDPattern.MatchString(f.ID) || !driveIDPattern.MatchString(f.Revision) {
		return errDriveScope
	}
	target := filesURL + "/" + f.ID + "/revisions/" + f.Revision + "?alt=media" // Keep every range on this revision.
	ctx = context.WithValue(ctx, mediaHeadKey{}, head)
	ctx = context.WithValue(ctx, spanRescueKey{}, func() bool { return (head == nil || isClosedChan(head)) && !s.cooling() })
	var read mediaRead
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
				if resp.Header.Get("Content-Range") != "" || resp.ContentLength >= 0 && resp.ContentLength != size {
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
	var tail rawBuffer
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return resume(ctx, mid, size, read, tail.collect) })
	g.Go(func() error { return resume(ctx, pos, mid, read, emit) })
	if err := g.Wait(); err != nil {
		return err
	}
	return emit(tail)
}
