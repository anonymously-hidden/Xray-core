package xdrive

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	mathrand "math/rand/v2"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/log"
	"golang.org/x/sync/errgroup"
)

const (
	rawProtocol     = "XDRVRAW2"
	rawTick         = 100 * time.Millisecond
	rawSlots        = 100
	rawMinFile      = 512 << 10
	rawMaxFile      = 2 << 20
	rawChunk        = 32 << 10
	rawReserve      = 4
	rawReadAhead    = 8
	rawPeekLimit    = 64 << 10
	rawMIME         = "application/x-xdrive-"
	rawStallTimeout = time.Minute
)

var (
	errWriteStopped = errors.New("write stopped")
	errBankClosed   = errors.New("Drive bank closed")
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
	files       map[string]Entry
	listed      time.Time // Local completion of the session lookup, before any anchor check.
	ended, gone bool
	changed     chan struct{} // Closed when this snapshot is superseded.
}

func (v *rawView) at(name string) driveFile {
	if f := v.files[name].file; f != nil {
		return *f
	}
	return driveFile{}
}

type rawStream struct {
	*Conn
	store                         *driveStorage
	sessionTTL                    time.Duration
	session, clientSlot           string // On the server, the discovered uplink slot zero.
	server                        bool
	owned                         [rawSlots]atomic.Pointer[string]
	started, inputStop, lock      chan struct{}
	stopOnce                      sync.Once
	input, output                 chan []byte
	writeDone, readDone, pollDone chan struct{}
	view                          atomic.Pointer[rawView] // One folder-scoped snapshot covers both directions.
}

func newRawConn(ctx context.Context, store *driveStorage, ttl time.Duration, session string, first *driveFile, release func()) *Conn {
	c := baseConn(ctx, release)
	s := &rawStream{
		Conn: c, store: store, sessionTTL: ttl, session: session, server: first != nil,
		started: make(chan struct{}), inputStop: make(chan struct{}), lock: make(chan struct{}, 1),
		input: make(chan []byte), output: make(chan []byte, 2), writeDone: make(chan struct{}), readDone: make(chan struct{}), pollDone: make(chan struct{}),
	}
	if first != nil {
		s.clientSlot = first.ID
	}
	s.view.Store(&rawView{changed: make(chan struct{})})
	c.reader, c.writer = s, s
	go s.poll()
	go func() {
		defer close(s.writeDone)
		err := s.write()
		if id := s.anchor(); err == nil && id != "" {
			key := closeProperty(s.server)
			err = store.writeFile(s.ctx, id, driveFile{Properties: map[string]string{key: "1"}}, nil, func(f driveFile) bool {
				return f.Properties[key] == "1" || s.view.Load().gone
			})
		}
		s.failOn(err)
	}()
	go s.read(first)
	return c
}

func (s *rawStream) stopWriting()          { s.stopOnce.Do(func() { close(s.inputStop) }) }
func (s *rawStream) chunks() <-chan []byte { return s.output }
func (s *rawStream) wait()                 { <-s.readDone }
func (s *rawStream) Err() error            { return cmp.Or(context.Cause(s.ctx), io.EOF) }
func (s *rawStream) Wake()                 {} // Polling has a fixed clock, including when idle.

func (s *rawStream) anchor() string {
	if id := s.owned[0].Load(); !s.server && id != nil {
		return *id
	}
	return s.clientSlot
}

func closeProperty(server bool) string {
	if server {
		return "xdriveServerClosed"
	}
	return "xdriveClientClosed"
}

func (s *rawStream) remaining(t time.Time) time.Duration {
	return max(rawStallTimeout, s.sessionTTL) - max(0, s.store.sinceCooldown(t))
}

func (s *rawStream) poll() {
	defer close(s.pollDone)
	if !s.server && waitContext(s.ctx, s.started) != nil {
		return
	}
	tick := time.NewTicker(rawTick)
	defer tick.Stop()
	key := flatten(rawName(s.session, true, 0))
	listCtx := traceDrive(s.ctx, sessionPrefix(s.session), "", "list")
	for s.ctx.Err() == nil {
		start := time.Now()
		entries, err := s.store.lookup(listCtx, sessionPrefix(s.session), false)
		if err != nil {
			s.fail(err)
			return
		}
		v := &rawView{files: entries, listed: time.Now(), changed: make(chan struct{})}
		if log.GetSeverity() >= log.Severity_Debug {
			previous := s.view.Load()
			for name, entry := range entries {
				f := entry.file
				if f.Revision == "" || f.Revision == previous.at(name).Revision {
					continue
				}
				kind, number, _ := strings.Cut(f.Description, ":")
				seq, err := strconv.ParseInt(number, 10, 64)
				if (kind == "data" || kind == "heartbeat") && err == nil && seq >= 0 && name == flatten(rawName(s.session, s.server, int(seq%rawSlots))) {
					driveEvent(s.ctx, name, f.Description, "listed", " bytes=", f.Size, " list_elapsed=", v.listed.Sub(start))
				}
			}
		}
		if id := s.anchor(); id != "" {
			f := v.at(key)
			if f.ID == "" { // A list can lag a write or omit a closing slot.
				f, err = s.store.readFile(s.ctx, id, "id,name,trashed,properties")
				if err != nil && err != errNotFound {
					s.fail(err)
					return
				}
				v.gone = err == errNotFound || f.Trashed
			}
			if !v.gone && (f.ID != id || f.Name != key || f.Properties["xdriveBank"] != rawProtocol) {
				s.fail(errDriveScope)
				return
			}
			v.ended = f.Properties[closeProperty(!s.server)] == "1"
		}
		close(s.view.Swap(v).changed)
		if v.gone || v.ended {
			s.stopWriting()
		}
		if v.gone || waitContext(s.ctx, tick.C) != nil {
			return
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
	for chunk := range slices.Chunk(p, 64<<10) {
		if err := sendUntil(s.ctx, s.input, bytes.Clone(chunk), deadline, s.inputStop); err != nil {
			return n, err
		}
		n += len(chunk)
	}
	return n, nil
}

func padding() []byte {
	b := make([]byte, 100+mathrand.IntN(901))
	rand.Read(b)
	return b
}

// The sender alone creates its bank. Publish slot zero before filling the rest.
func (s *rawStream) prepare(ctx context.Context) error {
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(4)
	for i := 1; i < rawSlots && ctx.Err() == nil; i++ {
		g.Go(func() error {
			f := driveFile{Name: rawName(s.session, !s.server, i), Description: receipt(int64(i - rawSlots))}
			id, err := s.store.commitFile(traceDrive(ctx, flatten(f.Name), f.Description, "setup"), "", f, padding(), nil)
			if err == nil {
				s.owned[i].Store(&id)
			}
			return err
		})
	}
	return g.Wait()
}

type outstanding struct {
	id, name, label, ack string
	sent, acknowledged   time.Time
	done                 chan struct{}
}

type rawWindow struct {
	pending []*outstanding // In sequence order, including heartbeats.
	limit   int
	unread  int // Publications beyond the highest observed ordered receipt.
}

func (w *rawWindow) observe(ctx context.Context, v *rawView, now time.Time) (int, error) {
	count := 0
	var latency time.Duration
	w.unread = len(w.pending)
	for i, p := range w.pending {
		f := v.at(p.name)
		if f.ID != "" && f.ID != p.id {
			return 0, errDriveScope
		}
		if p.acknowledged.IsZero() && f.Description == p.ack {
			p.acknowledged = now
			driveEvent(ctx, p.name, p.label, "receipt_seen", " since_schedule=", now.Sub(p.sent), " snapshot_age=", now.Sub(v.listed))
		}
		if !p.acknowledged.IsZero() {
			w.unread = len(w.pending) - i - 1
			// Only an exact receipt AND a completed upload free the next slot for reuse.
			if count == i && isClosedChan(p.done) {
				count++
				latency = max(latency, p.acknowledged.Sub(p.sent))
			}
		}
	}
	w.pending = w.pending[count:]
	switch {
	case latency > 2*time.Second:
		w.limit = max(rawMinFile, w.limit/2)
	case count > 0 && latency <= time.Second:
		w.limit = min(rawMaxFile, w.limit+(128<<10))
	}
	return count, nil
}

// Feedback changes segment size and suppresses idle work, never the data clock.
func (w *rawWindow) flushLimit(hasData bool) int {
	if len(w.pending) >= rawSlots {
		return 0
	}
	if !hasData && (w.unread >= rawReserve || len(w.pending) >= rawSlots-rawReserve) {
		return 0
	}
	if w.unread >= rawReserve {
		return rawMinFile
	}
	return w.limit
}

func (s *rawStream) write() (err error) {
	var buf bytes.Buffer
	var ready time.Time
	select {
	case b := <-s.input:
		buf.Write(b)
		ready = time.Now()
	case <-s.inputStop:
		return nil
	case <-s.ctx.Done():
		return context.Cause(s.ctx)
	}
	close(s.started)
	tick := time.NewTicker(rawTick)
	defer tick.Stop()
	g, ctx := errgroup.WithContext(s.ctx)
	defer func() {
		s.failOn(err)
		err = cmp.Or(g.Wait(), err)
	}()
	w := rawWindow{limit: rawMinFile}
	var seq int64
	var waitLogged bool
	last := time.Now()
	stop := s.inputStop
	for {
		var input chan []byte
		if stop != nil && buf.Len() < w.limit {
			input = s.input
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case b := <-input:
			if buf.Len() == 0 {
				ready = time.Now()
			}
			buf.Write(b)
			continue
		case <-stop:
			stop = nil
			continue
		case <-tick.C:
		}
		v, now := s.view.Load(), time.Now()
		n, err := w.observe(ctx, v, now)
		if err != nil {
			return err
		}
		if n > 0 {
			last = now
			s.markProgress()
		}
		if stop == nil && buf.Len() == 0 && len(w.pending) == 0 {
			return nil
		}
		if v.gone {
			return io.ErrClosedPipe
		}
		if s.remaining(last) <= 0 {
			return errors.New("timed out waiting for Drive slot or receipt")
		}
		limit := w.flushLimit(buf.Len() > 0)
		if stop == nil && buf.Len() == 0 {
			continue
		}
		i := int(seq % rawSlots)
		id := s.owned[i].Load()
		cooling := s.store.cooling()
		if limit == 0 || cooling || seq != 0 && id == nil {
			if buf.Len() > 0 && !waitLogged && now.Sub(ready) >= time.Second {
				waitLogged = true
				driveEvent(ctx, flatten(rawName(s.session, !s.server, i)), "data:"+strconv.FormatInt(seq, 10), "send_wait",
					" ready_wait=", now.Sub(ready), " buffered=", buf.Len(), " pending=", len(w.pending), " unread=", w.unread,
					" ring_full=", len(w.pending) >= rawSlots, " slot_created=", id != nil, " quota_cooldown=", cooling)
			}
			continue
		}
		waitLogged = false
		name := rawName(s.session, !s.server, i)
		label := strconv.FormatInt(seq, 10)
		data := bytes.Clone(buf.Next(min(buf.Len(), limit)))
		var wait time.Duration
		meta := driveFile{Description: "data:" + label}
		if len(data) == 0 {
			meta.Description, data = "heartbeat:"+label, padding()
		} else {
			wait, ready = now.Sub(ready), now
		}
		p := &outstanding{name: flatten(name), label: meta.Description, ack: receipt(seq), sent: now, done: make(chan struct{})}
		driveEvent(ctx, p.name, p.label, "scheduled", " bytes=", len(data), " ready_wait=", wait,
			" backlog_bytes=", buf.Len(), " pending=", len(w.pending), " unread=", w.unread, " segment_limit=", limit)
		covered := func(f driveFile) bool { return f.Description == p.ack }
		publish := func(id string) (string, error) {
			id, err := s.store.commitFile(traceDrive(ctx, p.name, p.label, "upload"), id, meta, data, covered)
			driveEvent(ctx, p.name, p.label, "upload_done", " elapsed=", time.Since(p.sent), " ok=", err == nil)
			return id, err
		}
		if seq == 0 {
			meta.Name = name
			if !s.server {
				meta.Properties = map[string]string{"xdriveBank": rawProtocol}
			}
			first, err := publish("")
			if err != nil {
				return err
			}
			s.owned[0].Store(&first)
			p.id = first
			close(p.done)
			g.Go(func() error { return s.prepare(ctx) })
		} else {
			p.id = *id
			g.Go(func() error {
				defer close(p.done)
				_, err := publish(p.id)
				return err
			})
		}
		w.pending = append(w.pending, p)
		seq++
	}
}

func (s *rawStream) Close() error {
	<-s.writeDone
	if !s.server && s.anchor() == "" && s.ctx.Err() == nil { // Closed before the first write.
		s.fail(nil)
		<-s.readDone
		<-s.pollDone
		return nil
	}
	<-s.readDone
	err := context.Cause(s.ctx)
	s.fail(nil)
	<-s.pollDone
	if s.server {
		ctx, cancel := context.WithTimeout(context.Background(), driveReconnectGrace)
		defer cancel()
		return cmp.Or(err, s.store.deleteBank(ctx, sessionPrefix(s.session), s.clientSlot))
	}
	return err
}

type rawRead struct {
	cancel   context.CancelFunc
	slot     driveFile // Identity from a folder-scoped lookup; may describe a previous lap.
	seq      int64
	label    string
	direct   <-chan rawPrefix
	data     chan []byte
	head     chan struct{}
	headAt   time.Time                 // Set before closing head; queued readers do not run a head timeout.
	prefix   atomic.Pointer[rawPrefix] // A direct prefix accepted before the revision GET can be skipped.
	offset   int64
	revision driveFile // Published by the revision worker before its first chunk or channel close.
	err      error
	selected time.Time
}

func rawMediaType(description string, size int64) string {
	return rawMIME + strings.Replace(description, ":", "-", 1) + "-" + strconv.FormatInt(size, 10)
}

func (j *rawRead) matches(f driveFile) bool {
	return f.Revision != "" && (f.Description == "data:"+j.label || f.Description == "heartbeat:"+j.label)
}

// Every known slot can wait for its own revision, even across a hole in the listing.
func (s *rawStream) readRevision(ctx context.Context, j *rawRead) error {
	start := time.Now()
	reported := false
	for {
		v := s.view.Load()
		f := v.at(j.slot.Name)
		if v.gone || v.ended {
			return errBankClosed
		}
		if f.ID != "" && f.ID != j.slot.ID {
			return errDriveScope
		}
		if j.matches(j.slot) {
			f = j.slot // Includes the revision obtained by listener discovery.
		}
		if j.matches(f) {
			if f.Description == "heartbeat:"+j.label && (f.Size < 100 || f.Size > 1000) {
				return errDriveScope
			}
			j.revision = f
			if p := j.prefix.Load(); p != nil {
				if !p.matches(f) {
					return errDriveScope
				}
				j.offset = int64(len(p.data))
			}
			driveEvent(ctx, f.Name, f.Description, "read_start", " wait_for_sequence=", time.Since(start), " read_ahead_wait=", start.Sub(j.selected), " offset=", j.offset)
			return s.store.readRaw(traceDrive(ctx, f.Name, f.Description, "revision"), f, j.offset, j.head, func(b []byte) error {
				return sendUntil(ctx, j.data, b, nil, nil)
			})
		}
		if isClosedChan(j.head) {
			if !reported && v.listed.Sub(j.headAt) >= time.Second {
				driveEvent(ctx, j.slot.Name, "seq:"+j.label, "sequence_wait", " waited=", time.Since(j.headAt), " id_known=true has_revision=", f.Revision != "")
				reported = true
			}
			if s.remaining(j.headAt) <= 0 {
				return errors.New("timed out waiting for Drive sequence ", j.seq)
			}
		}
		if err := waitContext(ctx, v.changed); err != nil {
			return err
		}
	}
}

type rawPrefix struct {
	description string
	size        int64
	data        []byte
}

func (p *rawPrefix) matches(f driveFile) bool {
	return f.Description == p.description && f.Size == p.size && f.MimeType == rawMediaType(f.Description, f.Size)
}

// The type, sequence, size and bytes must all come from the SAME media response.
func (s *driveStorage) peek(ctx context.Context, j *rawRead) (p rawPrefix) {
	r := mediaRead{size: rawPeekLimit, byteRange: "bytes=0-65535", consume: func(resp *http.Response) error {
		typ := resp.Header.Get("Content-Type")
		size, err := strconv.ParseInt(typ[strings.LastIndexByte(typ, '-')+1:], 10, 64)
		if err != nil || size <= 0 || size > rawMaxFile {
			return nil
		}
		description := "data:" + j.label
		if typ != rawMediaType(description, size) {
			description = "heartbeat:" + j.label
			if typ != rawMediaType(description, size) || size < 100 || size > 1000 {
				return nil
			}
		}
		n := min(size, int64(rawPeekLimit))
		wireSize := n
		var body io.Reader = resp.Body
		switch resp.StatusCode {
		case http.StatusOK:
			if resp.Header.Get("Content-Range") != "" {
				return nil
			}
			wireSize = size
			if size > n {
				body = io.LimitReader(body, n)
			}
		case http.StatusPartialContent:
			if resp.Header.Get("Content-Range") != fmt.Sprintf("bytes 0-%d/%d", n-1, size) {
				return nil
			}
		default:
			return nil
		}
		if encoding := resp.Header.Get("Content-Encoding"); encoding != "" && encoding != "identity" {
			return nil
		}
		if resp.ContentLength >= 0 && resp.ContentLength != wireSize {
			return nil
		}
		if b, err := readAdapterBody(body, n); err == nil && int64(len(b)) == n {
			p = rawPrefix{description: description, size: size, data: b}
		}
		return nil
	}}
	ctx = traceDrive(ctx, j.slot.Name, "seq:"+j.label, "direct")
	// Leave reserved head permits available for the immutable GET if this probe stalls.
	s.request(context.WithValue(ctx, mediaReadKey{}, &r), mediaLane, http.MethodGet, filesURL+"/"+j.slot.ID+"?alt=media&supportsAllDrives=true", "", nil, 0, nil)
	return p
}

// The head can probe immediately. Nearby slots share one extra probe start per tick.
func (s *rawStream) probeSlot(ctx context.Context, j *rawRead, result chan<- rawPrefix, budget <-chan time.Time) {
	tick := time.NewTicker(rawTick)
	defer tick.Stop()
	for ctx.Err() == nil {
		if !isClosedChan(j.head) {
			select {
			case <-ctx.Done():
				return
			case <-j.head:
			case <-budget:
			}
		}
		v := s.view.Load()
		f := v.at(j.slot.Name)
		if v.gone || v.ended || f.ID != "" && f.ID != j.slot.ID || j.matches(f) {
			return
		}
		if !s.store.cooling() {
			if p := s.store.peek(ctx, j); p.data != nil {
				result <- p
				return
			}
		}
		if waitContext(ctx, tick.C) != nil {
			return
		}
	}
}

func (s *rawStream) deliver(ctx context.Context, j *rawRead) (string, error) {
	j.headAt = time.Now()
	close(j.head)
	direct := j.direct
	var prefix rawPrefix
	var skip int
	first := true
	output := func(description string, b []byte) error {
		if !strings.HasPrefix(description, "data:") || len(b) == 0 {
			return nil
		}
		if err := sendUntil(ctx, s.output, b, nil, s.closing); err != nil && ctx.Err() != nil {
			return err
		}
		if isClosedChan(s.closing) {
			s.markProgress()
		} else if first {
			driveEvent(ctx, j.slot.Name, description, "first_output", " selected_to_head=", j.headAt.Sub(j.selected), " head_to_output=", time.Since(j.headAt))
		}
		first = false
		return nil
	}
	for {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case p := <-direct:
			direct = nil
			v := s.view.Load()
			if v.gone || v.ended {
				return "", errBankClosed
			}
			if f := v.at(j.slot.Name); f.ID != "" && (f.ID != j.slot.ID || j.matches(f) && !p.matches(f)) {
				return "", errDriveScope
			}
			prefix, skip = p, len(p.data)
			if int64(skip) < p.size {
				j.prefix.Store(&prefix)
			}
			driveEvent(ctx, j.slot.Name, p.description, "direct_hit", " bytes=", skip, " total=", p.size)
			if err := output(p.description, p.data); err != nil || int64(skip) == p.size {
				return p.description, err
			}
		case b, ok := <-j.data:
			direct = nil
			if !ok {
				if prefix.data != nil && j.err == errBankClosed {
					return "", io.ErrUnexpectedEOF
				}
				return j.revision.Description, j.err
			}
			if j.offset != 0 {
				skip = 0 // The revision request already started at the end of the direct prefix.
			} else if skip > 0 {
				n := min(skip, len(b))
				overlap := len(prefix.data) - skip
				if !prefix.matches(j.revision) || !bytes.Equal(b[:n], prefix.data[overlap:overlap+n]) {
					return "", errDriveScope
				}
				b, skip = b[n:], skip-n
			}
			if err := output(j.revision.Description, b); err != nil {
				return "", err
			}
		}
	}
}

func (s *rawStream) read(first *driveFile) {
	defer close(s.readDone)
	defer close(s.output)
	ctx, cancel := context.WithCancel(s.ctx)
	var reads sync.WaitGroup
	defer reads.Wait()
	var clears errgroup.Group
	clears.SetLimit(rawSlots) // A slow receipt must not occupy an ordered read-ahead slot.
	defer clears.Wait()
	defer cancel()
	jobs := make(chan *rawRead, rawReadAhead-1)
	budget := time.NewTicker(rawTick)
	defer budget.Stop()
	reads.Go(func() {
		defer close(jobs)
		var known [rawSlots]string
		var direct bool
		// A job may probe once its predecessor one probe window back has drained.
		predecessors := make([]<-chan struct{}, min(4, max(1, cap(s.store.permits[mediaLane])/4)))
		if first != nil {
			known[0] = first.ID
			if sleepContext(ctx, 2*rawTick) != nil {
				return
			}
		}
		for n := int64(0); ctx.Err() == nil; n++ {
			i := int(n % rawSlots)
			key := flatten(rawName(s.session, s.server, i))
			label := strconv.FormatInt(n, 10)
			waiting := time.Now()
			reported := false
			for ctx.Err() == nil {
				v := s.view.Load()
				f := v.at(key)
				if v.gone || v.ended {
					return
				}
				if f.ID != "" && known[i] != "" && f.ID != known[i] {
					s.fail(errDriveScope)
					return
				}
				if n == 0 && first != nil && first.Revision != "" {
					f = *first // Discovery already identified this immutable revision.
				}
				if f.ID == "" && known[i] != "" {
					f = driveFile{Name: key, ID: known[i]}
				}
				if f.ID != "" {
					if n == 0 {
						direct = f.Description == "data:0" && f.MimeType == rawMediaType("data:0", f.Size)
						if !s.server && sleepContext(ctx, 2*rawTick) != nil {
							return
						}
					}
					known[i] = f.ID
					jobCtx, stop := context.WithCancel(ctx)
					j := &rawRead{slot: f, seq: n, label: label, cancel: stop, data: make(chan []byte, rawMaxFile/rawChunk+1), head: make(chan struct{}), selected: time.Now()}
					index := n % int64(len(predecessors))
					after := predecessors[index]
					predecessors[index] = jobCtx.Done()
					if direct && !j.matches(f) {
						result := make(chan rawPrefix, 1)
						j.direct = result
						reads.Go(func() {
							if after == nil || waitContext(jobCtx, after) == nil {
								s.probeSlot(jobCtx, j, result, budget.C)
							}
						})
					}
					if sendUntil(ctx, jobs, j, nil, nil) != nil {
						j.cancel()
						return
					}
					reads.Go(func() {
						j.err = s.readRevision(jobCtx, j)
						close(j.data)
					})
					break
				}
				if s.server || n > 0 {
					if !reported && v.listed.Sub(waiting) >= time.Second {
						driveEvent(ctx, key, "seq:"+label, "sequence_wait", " waited=", time.Since(waiting), " id_known=false has_revision=false")
						reported = true
					}
					if s.remaining(waiting) <= 0 {
						s.fail(errors.New("timed out waiting for Drive slot ", i))
						return
					}
				}
				if waitContext(ctx, v.changed) != nil {
					return
				}
			}
		}
	})
	for j := range jobs {
		description, err := s.deliver(ctx, j)
		j.cancel()
		if err != nil {
			if err != errBankClosed {
				s.fail(err)
			}
			return
		}
		clears.Go(func() error {
			start := time.Now()
			driveEvent(ctx, j.slot.Name, description, "receipt_start", " selected_to_receipt=", start.Sub(j.selected))
			covered := func(f driveFile) bool {
				if f.Description == "" {
					return s.view.Load().gone
				}
				kind, label, _ := strings.Cut(f.Description, ":")
				n, err := strconv.ParseInt(label, 10, 64)
				return (kind == "data" || kind == "heartbeat" || kind == "read") && err == nil && n > j.seq && (n-j.seq)%rawSlots == 0
			}
			err := s.store.writeFile(traceDrive(s.ctx, j.slot.Name, description, "receipt"), j.slot.ID, driveFile{Description: receipt(j.seq)}, padding(), covered)
			driveEvent(s.ctx, j.slot.Name, description, "receipt_done", " elapsed=", time.Since(start), " ok=", err == nil)
			s.failOn(err)
			return err
		})
	}
}

type rawBuffer []byte

func (b *rawBuffer) collect(p []byte) error {
	*b = append(*b, p...)
	return nil
}

func (s *driveStorage) readRaw(ctx context.Context, f driveFile, pos int64, head <-chan struct{}, emit func([]byte) error) error {
	size := f.Size
	if pos < 0 || pos >= size || size > rawMaxFile || !driveIDPattern.MatchString(f.ID) || !driveIDPattern.MatchString(f.Revision) {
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
			bodyStart := time.Now()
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
				if *pos == start {
					if t, ok := ctx.Value(driveTraceKey{}).(driveTrace); ok {
						driveEvent(ctx, t.slot, t.publication, "revision_chunk", " offset=", start, " bytes=", len(b), " after_headers=", time.Since(bodyStart))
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
		last := time.Now()
		for attempt := 1; ; attempt++ {
			before := from
			err := get(ctx, &read, &from, end, out)
			if from > before {
				last = time.Now()
			}
			unavailable := err == errNotFound || err == errDriveRange
			if err == nil || isAuthError(err) || ctx.Err() != nil || attempt >= driveMaxAttempts && !unavailable || s.sinceCooldown(last) >= rawStallTimeout {
				return err
			}
			if sleepContext(ctx, rawTick) != nil {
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
