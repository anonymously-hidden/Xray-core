package xdrive

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"io"
	mathrand "math/rand/v2"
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
	rawProtocol     = "XDRVRAW3W"
	rawSetupDone    = "xdriveSetupDone"
	rawTick         = 100 * time.Millisecond
	rawSlots        = 100
	rawMinFile      = 512 << 10
	rawMaxFile      = 2 << 20
	rawReserve      = 4
	rawMIME         = "application/x-xdrive-"
	rawStallTimeout = time.Minute
	rawIdleTTL      = time.Minute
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
	expired     map[string]Entry // Exact IDs from the complete idle LIST, keyed by ID.
	listed      time.Time        // Local completion of the session lookup, before any anchor check.
	ended, gone bool
	changed     chan struct{} // Closed when this snapshot is superseded.
}

// A slot ID is bound once: by the client's create, or by a scoped LIST on the server.
type rawSlot struct {
	id    string
	ready chan struct{}
}

func (slot *rawSlot) known() string {
	if isClosedChan(slot.ready) {
		return slot.id
	}
	return ""
}

func (slot *rawSlot) bind(id string) {
	slot.id = id
	close(slot.ready)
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
	outgoing, incoming            [rawSlots]rawSlot
	started, inputStop, lock      chan struct{}
	stopOnce                      sync.Once
	input, output                 chan []byte
	writeDone, readDone, pollDone chan struct{}
	view                          atomic.Pointer[rawView] // One folder-scoped snapshot covers both directions.
}

func newRawConn(ctx context.Context, store *driveStorage, ttl time.Duration, session string, discovery map[string]Entry, release func()) *Conn {
	c := baseConn(ctx, release)
	s := &rawStream{
		Conn: c, store: store, sessionTTL: ttl, session: session, server: discovery != nil,
		started: make(chan struct{}), inputStop: make(chan struct{}), lock: make(chan struct{}, 1),
		input: make(chan []byte), output: make(chan []byte, 2), writeDone: make(chan struct{}), readDone: make(chan struct{}), pollDone: make(chan struct{}),
	}
	for i := range rawSlots {
		s.outgoing[i].ready = make(chan struct{})
		s.incoming[i].ready = make(chan struct{})
	}
	if s.server {
		s.clientSlot = discovery[flatten(rawName(session, true, 0))].file.ID
		s.failOn(s.learnSlots(discovery))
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
	go s.readWindow()
	return c
}

func (s *rawStream) stopWriting()          { s.stopOnce.Do(func() { close(s.inputStop) }) }
func (s *rawStream) chunks() <-chan []byte { return s.output }
func (s *rawStream) wait()                 { <-s.readDone }
func (s *rawStream) Err() error            { return cmp.Or(context.Cause(s.ctx), io.EOF) }
func (s *rawStream) Wake()                 {} // Polling has a fixed clock, including when idle.

func (s *rawStream) anchor() string {
	if !s.server {
		return s.outgoing[0].known()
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
		entries, err := s.store.lookup(listCtx, sessionPrefix(s.session), false, s.server)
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
				if kind == "data" && err == nil && seq >= 0 && name == flatten(rawName(s.session, s.server, int(seq%rawSlots))) {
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
		v.expired = s.expiredBank(v)
		if s.server && !v.gone && !v.ended && v.expired == nil {
			if err := s.learnSlots(entries); err != nil {
				s.fail(err)
				return
			}
		}
		if v.expired != nil {
			v.gone = true
		}
		close(s.view.Swap(v).changed)
		if v.expired != nil {
			// Expiry is a close transition for this bank. The ordered close path
			// joins its workers before deleting the observed IDs, anchor last.
			s.fail(errBankClosed)
		}
		if v.gone || v.ended {
			s.stopWriting()
		}
		if v.gone || waitContext(s.ctx, tick.C) != nil {
			return
		}
	}
}

func (s *rawStream) expiredBank(v *rawView) map[string]Entry {
	if !s.server || v.gone || v.ended || len(v.files) != 2*rawSlots || s.clientSlot == "" {
		return nil
	}
	anchor := v.at(flatten(rawName(s.session, true, 0)))
	if anchor.ID != s.clientSlot ||
		anchor.Properties["xdriveBank"] != rawProtocol || anchor.Properties[rawSetupDone] != "1" {
		return nil
	}
	for _, entry := range v.files {
		if entry.file == nil || entry.file.modifiedAge < rawIdleTTL {
			return nil
		}
	}
	ids := make(map[string]Entry, len(v.files))
	for _, up := range [2]bool{true, false} {
		for i := range rawSlots {
			name := flatten(rawName(s.session, up, i))
			f := v.at(name)
			if f.Name != name || f.Trashed || !driveIDPattern.MatchString(f.ID) ||
				len(f.Parents) != 1 || f.Parents[0] != s.store.folder ||
				f.Size <= 0 || f.Size > rawMaxFile || f.MimeType != rawMediaType(f.Description, f.Size) {
				return nil
			}
			kind, generation, _ := strings.Cut(f.Description, ":")
			seq, err := strconv.ParseInt(generation, 10, 64)
			if err != nil || kind != "data" && kind != "read" || generation != strconv.FormatInt(seq, 10) ||
				seq < 0 && (kind != "read" || seq != int64(i-rawSlots)) ||
				seq >= 0 && seq%rawSlots != int64(i) {
				return nil
			}
			slot := &s.outgoing[i]
			if up {
				slot = &s.incoming[i]
			}
			if known := slot.known(); known != "" && known != f.ID {
				return nil
			}
			if _, duplicate := ids[f.ID]; duplicate {
				return nil
			}
			ids[f.ID] = v.files[name]
		}
	}
	return ids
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

// Set up both banks alongside the first data upload. Only slot zero carries application data at creation.
func (s *rawStream) prepare(parent context.Context) error {
	g, ctx := errgroup.WithContext(parent)
	g.SetLimit(4)
	for i := range rawSlots {
		for direction, bank := range []*[rawSlots]rawSlot{&s.incoming, &s.outgoing} {
			up := direction == 1
			if up && i == 0 {
				continue
			}
			if ctx.Err() != nil {
				return g.Wait()
			}
			g.Go(func() error {
				f := driveFile{Name: rawName(s.session, up, i), Description: receipt(int64(i - rawSlots))}
				if i < rawWindowReads {
					f.Properties = map[string]string{"xdriveBank": rawProtocol}
				}
				covered := func(stored driveFile) bool {
					// The server can already have published to this newly created downlink slot.
					return !up && (stored.Description == "data:"+strconv.Itoa(i) || stored.Description == receipt(int64(i)))
				}
				id, err := s.store.commitFile(traceDrive(ctx, flatten(f.Name), f.Description, "setup"), "", f, padding(), covered)
				if err == nil {
					bank[i].bind(id)
				}
				return err
			})
		}
	}
	if err := g.Wait(); err != nil {
		return err
	}
	if err := waitContext(parent, s.outgoing[0].ready); err != nil {
		return err
	}
	return s.store.writeFile(parent, s.anchor(), driveFile{Properties: map[string]string{rawSetupDone: "1"}}, nil, func(f driveFile) bool {
		return f.Properties[rawSetupDone] == "1"
	})
}

// Remember identities, not publication state. A later LIST can be stale or omit a known file.
func (s *rawStream) learnSlots(files map[string]Entry) error {
	for i := range rawSlots {
		for direction, bank := range []*[rawSlots]rawSlot{&s.outgoing, &s.incoming} {
			up := direction == 1
			f := files[flatten(rawName(s.session, up, i))].file
			if f == nil {
				continue
			}
			if id := bank[i].known(); id != "" {
				if id != f.ID {
					return errDriveScope
				}
				continue
			}
			if !up && f.Description != receipt(int64(i-rawSlots)) {
				return errDriveScope
			}
			bank[i].bind(f.ID)
		}
	}
	return nil
}

type outstanding struct {
	slot               *rawSlot
	name, label, ack   string
	sent, acknowledged time.Time
	done               chan struct{}
}

type rawWindow struct {
	pending []*outstanding // In sequence order.
	limit   int
	unread  int // Publications beyond the highest observed ordered receipt.
}

func (w *rawWindow) observe(ctx context.Context, v *rawView, now time.Time) (int, error) {
	count := 0
	var latency time.Duration
	w.unread = len(w.pending)
	for i, p := range w.pending {
		f := v.at(p.name)
		id := p.slot.known()
		if id != "" && f.ID != "" && f.ID != id {
			return 0, errDriveScope
		}
		if id != "" && f.ID == id && p.acknowledged.IsZero() && f.Description == p.ack {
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

// Feedback changes segment size and can delay a full ring, never the data clock.
func (w *rawWindow) flushLimit() int {
	if len(w.pending) >= rawSlots {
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
	if !s.server {
		g.Go(func() error { return s.prepare(ctx) })
	}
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
		if v.gone {
			return io.ErrClosedPipe
		}
		if stop == nil && buf.Len() == 0 && len(w.pending) == 0 {
			return nil
		}
		if len(w.pending) != 0 && s.remaining(last) <= 0 {
			return errors.New("timed out waiting for Drive receipt")
		}
		if buf.Len() == 0 {
			continue
		}
		if len(w.pending) == 0 {
			last = ready
			if s.remaining(last) <= 0 {
				return errors.New("timed out waiting for Drive slot")
			}
		}
		limit := w.flushLimit()
		i := int(seq % rawSlots)
		slot := &s.outgoing[i]
		id := slot.known()
		create := seq == 0 && !s.server
		cooling := s.store.cooling()
		if limit == 0 || cooling || !create && id == "" {
			if buf.Len() > 0 && !waitLogged && now.Sub(ready) >= time.Second {
				waitLogged = true
				driveEvent(ctx, flatten(rawName(s.session, !s.server, i)), "data:"+strconv.FormatInt(seq, 10), "send_wait",
					" ready_wait=", now.Sub(ready), " buffered=", buf.Len(), " pending=", len(w.pending), " unread=", w.unread,
					" ring_full=", len(w.pending) >= rawSlots, " slot_created=", id != "", " quota_cooldown=", cooling)
			}
			continue
		}
		waitLogged = false
		name := rawName(s.session, !s.server, i)
		label := strconv.FormatInt(seq, 10)
		data := bytes.Clone(buf.Next(min(buf.Len(), limit)))
		wait := now.Sub(ready)
		ready = now
		meta := driveFile{Description: "data:" + label}
		p := &outstanding{slot: slot, name: flatten(name), label: meta.Description, ack: receipt(seq), sent: now, done: make(chan struct{})}
		driveEvent(ctx, p.name, p.label, "scheduled", " bytes=", len(data), " ready_wait=", wait,
			" backlog_bytes=", buf.Len(), " pending=", len(w.pending), " unread=", w.unread, " segment_limit=", limit)
		covered := func(f driveFile) bool { return f.Description == p.ack }
		if create {
			meta.Name = name
			meta.Properties = map[string]string{"xdriveBank": rawProtocol}
		}
		g.Go(func() error {
			defer close(p.done)
			published, err := s.store.commitFile(traceDrive(ctx, p.name, p.label, "upload"), id, meta, data, covered)
			if create && err == nil {
				slot.bind(published)
			}
			driveEvent(ctx, p.name, p.label, "upload_done", " elapsed=", time.Since(p.sent), " ok=", err == nil)
			return err
		})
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
	// The listener can collect this bank later if setup was interrupted. Keep
	// its discovery anchor while a late client create may still commit.
	view := s.view.Load()
	if s.server && view.at(flatten(rawName(s.session, true, 0))).Properties[rawSetupDone] == "1" {
		ctx, cancel := context.WithTimeout(context.Background(), driveReconnectGrace)
		defer cancel()
		if view.expired != nil {
			// The forced close canceled the writer, so publish its close marker
			// here before a partial delete can leave the peer polling the anchor.
			key := closeProperty(true)
			if e := s.store.writeFile(ctx, s.clientSlot, driveFile{Properties: map[string]string{key: "1"}}, nil, func(f driveFile) bool {
				return f.ID == s.clientSlot && f.Properties[key] == "1"
			}); e != nil {
				return e // Do not begin deletion; the listener can collect this bank later.
			}
			return cmp.Or(s.store.deleteBankIDs(ctx, view.expired, s.clientSlot), err)
		}
		return cmp.Or(err, s.store.deleteBank(ctx, sessionPrefix(s.session), s.clientSlot))
	}
	return err
}

func rawMediaType(description string, size int64) string {
	return rawMIME + strings.Replace(description, ":", "-", 1) + "-" + strconv.FormatInt(size, 10)
}
