package xdrive

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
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

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/signal"
	"github.com/xtls/xray-core/common/signal/done"
	"golang.org/x/sync/errgroup"
)

const (
	rawProtocol      = "XDRVRAW4"
	rawSetupDone     = "xdriveSetupDone"
	rawTick          = 100 * time.Millisecond
	rawListInterval  = 500 * time.Millisecond
	rawSlots         = 100
	rawPublishWindow = 32
	rawInitialSlots  = 10
	rawMinFile       = 512 << 10
	rawMaxFile       = 2 << 20
	rawMIME          = "application/x-xdrive-"
	rawStallTimeout  = time.Minute
	rawIdleTTL       = time.Minute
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
	files       driveFiles
	next        chan struct{}   // Closed when poll publishes the next snapshot.
	expired     map[string]bool // Exact IDs from the complete idle LIST.
	ended, gone bool
}

func (v *rawView) lists(key, number string) bool {
	if v == nil {
		return false
	}
	f := v.files[key]
	return f != nil && (f.Description == "data:"+number || f.Description == "pad:"+number)
}

// The client can observe an ID in LIST before its create returns. Both must
// agree; only the create response (or a server LIST) releases the slot for I/O.
type rawSlot struct {
	key, id     string
	ready       chan struct{}
	publication atomic.Pointer[publication]
}

// A slot becomes reusable only when the upload returned and LIST saw its exact receipt.
type publication struct {
	seq       int64
	at        time.Time
	ack, done chan struct{}
}

// Each pair is downlink then uplink, so a prefix covers both initial windows.
type rawBank [2 * rawSlots]rawSlot

type bankSide int

const (
	serverBank bankSide = iota // Downlink, published by the server.
	clientBank                 // Uplink, published by the client.
)

var (
	bankDirs   = [...]string{downlinkDir, uplinkDir}
	closedFlag = [...]string{"xdriveServerClosed", "xdriveClientClosed"}
)

func (side bankSide) peer() bankSide { return 1 - side }

func newRawBank(session string) *rawBank {
	b := new(rawBank)
	for n := range b {
		b[n] = rawSlot{key: rawName(session, bankSide(n%2), n/2), ready: make(chan struct{})}
	}
	return b
}

func (b *rawBank) slot(side bankSide, seq int64) *rawSlot {
	return &b[2*int(seq%rawSlots)+int(side)]
}

func (slot *rawSlot) known() string {
	if isClosedChan(slot.ready) {
		return slot.id
	}
	return ""
}

// Called under learnMu. Once ready closes, id is immutable for the workers.
func (slot *rawSlot) identify(id string, ready bool) error {
	if id == "" || slot.id != "" && slot.id != id {
		return errDriveScope
	}
	if !isClosedChan(slot.ready) {
		slot.id = id
		if ready {
			close(slot.ready)
		}
	}
	return nil
}

type driveFiles map[string]*driveFile

func (files driveFiles) at(name string) driveFile {
	return *cmp.Or(files[name], new(driveFile))
}

type rawStream struct {
	*Conn
	*rawBank
	store                         *driveStorage
	sessionTTL                    time.Duration
	session                       string
	local                         bankSide
	initialReads                  int
	learnMu                       sync.Mutex // Discovery and the session LIST can supply the same server ID.
	lock                          chan struct{}
	inputStop                     *done.Instance
	input, output                 chan []byte
	writeDone, readDone, pollDone chan struct{}
	view                          atomic.Pointer[rawView] // One folder-scoped snapshot covers both directions.
	inbound                       atomic.Int64            // Highest inbound publication seen in LIST.
	limit, pending                atomic.Int32
}

func newRawStream(ctx context.Context, store *driveStorage, ttl time.Duration, session string, discovery driveFiles, readOffset time.Duration, release func()) *rawStream {
	c := baseConn(ctx, release)
	s := &rawStream{
		Conn: c, rawBank: newRawBank(session), store: store, sessionTTL: ttl, session: session, local: clientBank,
		inputStop: done.New(), lock: make(chan struct{}, 1),
		input: make(chan []byte), output: make(chan []byte, 2), writeDone: make(chan struct{}), readDone: make(chan struct{}), pollDone: make(chan struct{}),
		initialReads: max(1, min(rawInitialSlots, int(readOffset/rawTick))),
	}
	s.inbound.Store(-1)
	if discovery != nil {
		s.local = serverBank
		_, err := s.observeSlots(discovery, rawInitialSlots, time.Time{})
		s.failOn(err)
	}
	s.view.Store(&rawView{next: make(chan struct{})})
	s.limit.Store(rawMinFile)
	c.reader, c.writer = s, s
	go s.run()
	return s
}

func (s *rawStream) run() {
	defer close(s.writeDone)
	var first []byte
	if s.local == clientBank {
		select {
		case first = <-s.input:
		case <-s.inputStop.Wait():
		case <-s.ctx.Done():
		}
		if first == nil { // Unused clients never start polling or creating files.
			close(s.output)
			close(s.readDone)
			close(s.pollDone)
			return
		}
	}
	tick := time.Tick(rawTick)
	readCtx, endReads := context.WithCancel(s.ctx)
	go s.poll(endReads)
	go s.readPublications(readCtx)
	err := s.write(first, tick)
	if id := s.anchor(); err == nil && id != "" {
		err = s.store.setFlag(s.ctx, id, closedFlag[s.local], s.gone)
	}
	s.failOn(err)
}

func (s *rawStream) gone() bool { return s.view.Load().gone }

func (s *rawStream) chunks() <-chan []byte { return s.output }
func (s *rawStream) wait()                 { <-s.readDone }
func (s *rawStream) Err() error            { return cmp.Or(context.Cause(s.ctx), io.EOF) }
func (s *rawStream) Wake()                 {} // Polling has a fixed clock, including when idle.

func (b *rawBank) anchor() string { return b.slot(clientBank, 0).known() }

func (s *driveStorage) setFlag(ctx context.Context, id, key string, gone func() bool) error {
	_, err := s.commitFile(ctx, id, driveFile{Properties: map[string]string{key: "1"}}, nil, gone, func(f driveFile) bool { return f.Properties[key] == "1" })
	return err
}

func (s *rawStream) remaining(t time.Time) time.Duration {
	return max(rawStallTimeout, s.sessionTTL) - max(0, s.store.sinceCooldown(t))
}

func (s *rawStream) poll(endReads context.CancelFunc) (err error) {
	defer close(s.pollDone)
	defer endReads()
	defer func() { s.failOn(err) }()
	tick := time.Tick(rawListInterval)
	key := s.slot(clientBank, 0).key
	path := sessionPrefix(s.session)
	listCtx := traceDrive(s.ctx, path, "", "list")
	_, tracing := listCtx.Value(driveTraceKey{}).(driveTrace)
	var clock drivePollClock
	for s.ctx.Err() == nil {
		start := time.Now()
		if tracing {
			clock.sample(listCtx, path, start)
		}
		entries, err := s.store.lookup(listCtx, path, s.local == serverBank)
		if err != nil {
			return err
		}
		v := &rawView{files: entries, next: make(chan struct{})}
		previous := s.view.Load()
		if id := s.anchor(); id != "" {
			f := v.files.at(key)
			if f.ID == "" { // A list can lag a write or omit a closing slot.
				f, err = s.store.metadata(s.ctx, id, key)
				if err != nil && err != errNotFound {
					return err
				}
				v.gone = err == errNotFound || f.Trashed
			}
			if !v.gone && (f.ID != id || f.Name != key || f.Properties["xdriveBank"] != rawProtocol) {
				return errDriveScope
			}
			v.ended = previous.ended || f.Properties[closedFlag[s.local.peer()]] == "1"
		}
		if v.expired = s.completeIDs(v, rawIdleTTL); v.expired != nil {
			v.gone = true
			s.fail(errBankClosed)
		} else if !v.gone {
			if _, err := s.observeSlots(entries, rawSlots, start); err != nil {
				return err
			}
		}
		s.view.Store(v)
		close(previous.next)
		if v.gone || v.ended {
			endReads()
			s.inputStop.Close()
		}
		if v.gone || waitContext(s.ctx, tick) != nil {
			break
		}
	}
	return nil
}

func (s *rawStream) completeIDs(v *rawView, minAge time.Duration) map[string]bool {
	if s.local != serverBank || v.gone || minAge > 0 && v.ended || len(v.files) != len(s.rawBank) {
		return nil
	}
	anchor := v.files.at(s.slot(clientBank, 0).key)
	if anchor.ID == "" || anchor.ID != s.anchor() || anchor.Properties["xdriveBank"] != rawProtocol || anchor.Properties[rawSetupDone] != "1" {
		return nil
	}
	return s.rawBank.ids(v.files, s.store.folder, minAge)
}

// Validate exactly the names, generations, parents and IDs observed in one scoped LIST.
func (b *rawBank) ids(files driveFiles, folder string, minAge time.Duration) map[string]bool {
	ids := make(map[string]bool, len(files))
	for n := range b {
		slot := &b[n]
		f, present := files[slot.key]
		if !present {
			continue
		}
		if f == nil || f.modifiedAge < minAge || ids[f.ID] || f.Name != slot.key || f.Trashed || !driveIDPattern.MatchString(f.ID) ||
			len(f.Parents) != 1 || f.Parents[0] != folder ||
			!f.validMedia() {
			return nil
		}
		seq, ok := f.generation()
		i := int64(n / 2)
		if !ok || seq < 0 && f.Description != receipt(i-rawSlots) || seq >= 0 && seq%rawSlots != i {
			return nil
		}
		if known := slot.known(); known != "" && known != f.ID {
			return nil
		}
		ids[f.ID] = true
	}
	if len(ids) != len(files) {
		return nil
	}
	return ids
}

func rawName(session string, side bankSide, i int) string {
	return strings.Join([]string{streamsDir, session, bankDirs[side], "s" + strconv.Itoa(i)}, flatSeparator)
}
func receipt(n int64) string { return "read:" + strconv.FormatInt(n, 10) }
func dataTag(n int64) string { return "data:" + strconv.FormatInt(n, 10) }
func padTag(n int64) string  { return "pad:" + strconv.FormatInt(n, 10) }

func (s *rawStream) writeUntil(p []byte, deadline, _ <-chan struct{}) (int, error) {
	stop := s.inputStop.Wait()
	if err := sendUntil(s.ctx, s.lock, struct{}{}, deadline, stop); err != nil {
		return 0, err
	}
	defer func() { <-s.lock }()
	n := 0
	for chunk := range slices.Chunk(p, 64<<10) {
		if err := sendUntil(s.ctx, s.input, bytes.Clone(chunk), deadline, stop); err != nil {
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

func (s *rawStream) put(ctx context.Context, slot *rawSlot, seq int64, op string, data []byte, reservedID string) error {
	label := dataTag(seq)
	f := driveFile{Description: label}
	var gone func() bool
	if op != "upload" {
		f.Description, data = receipt(seq), padding()
	}
	switch op {
	case "setup":
		label = f.Description
		f.ID = reservedID
	case "receipt":
		gone = s.gone
	}
	if op == "setup" || op == "upload" && seq == 0 && s.local == clientBank {
		f.Name = slot.key
		if seq == 0 || seq+rawSlots < rawInitialSlots {
			f.Properties = map[string]string{"xdriveBank": rawProtocol}
		}
	}
	covered := func(stored driveFile) bool {
		n, ok := stored.generation()
		switch op {
		case "setup":
			return ok && n == seq+rawSlots && slot == s.slot(serverBank, n)
		case "receipt":
			return ok && n > seq && n%rawSlots == seq%rawSlots
		default:
			return stored.Description == receipt(seq)
		}
	}
	id, err := s.store.commitFile(traceDrive(ctx, slot.key, label, op), slot.known(), f, data, gone, covered)
	if err == nil && f.Name != "" {
		s.learnMu.Lock()
		defer s.learnMu.Unlock()
		return slot.identify(id, true)
	}
	return err
}

func (s *rawStream) prepare(parent context.Context) error {
	ids, err := s.store.reserveSetupIDs(parent, len(s.rawBank)-1)
	if err != nil {
		return err
	}
	g, ctx := errgroup.WithContext(parent)
	g.SetLimit(10)
	warm := make(chan struct{})
	warmed := sync.OnceFunc(func() { close(warm) })
	for n := range s.rawBank {
		if n == int(clientBank) {
			continue
		}
		// Four cold creates establish connections. Pace later submissions so
		// available IDs stay ahead of the writer without a burst of new dials.
		if n > 4 && (waitContext(ctx, warm) != nil || sleepContext(ctx, rawTick) != nil) {
			break
		}
		id := ids[0]
		ids = ids[1:] // Only slots created by prepare consume IDs from this batch.
		g.Go(func() error {
			err := s.put(ctx, &s.rawBank[n], int64(n/2-rawSlots), "setup", nil, id)
			if err == nil {
				warmed()
			}
			return err
		})
	}
	if err := g.Wait(); err != nil {
		return err
	}
	if err := waitContext(parent, s.slot(clientBank, 0).ready); err != nil {
		return err
	}
	return s.store.setFlag(parent, s.anchor(), rawSetupDone, nil)
}

// Remember identities, not publication state. A later LIST can be stale or omit a known file.
func (s *rawStream) observeSlots(files driveFiles, width int, start time.Time) (bool, error) {
	s.learnMu.Lock()
	defer s.learnMu.Unlock()
	complete := true
	listed := time.Now()
	var lag time.Duration
	for n := range 2 * width {
		slot := &s.rawBank[n]
		f := files[slot.key]
		if f == nil {
			complete = complete && slot.known() != ""
			continue
		}
		if s.local == serverBank && slot.known() == "" && bankSide(n%2) == serverBank && f.Description != receipt(int64(n/2-rawSlots)) {
			return false, errDriveScope
		}
		if err := slot.identify(f.ID, s.local == serverBank); err != nil {
			return false, err
		}
		p := slot.publication.Load()
		if bankSide(n%2) != s.local && !strings.HasPrefix(f.Description, "read:") {
			if seq, ok := f.generation(); ok && seq > s.inbound.Load() && seq%rawSlots == int64(n/2) {
				s.inbound.Store(seq)
			}
			if !start.IsZero() && f.Revision != "" && f.Revision != s.view.Load().files.at(slot.key).Revision {
				driveEvent(s.ctx, slot.key, f.Description, "listed", " bytes=", f.Size, " list_elapsed=", listed.Sub(start))
			}
		}
		if !start.IsZero() && p != nil && !isClosedChan(p.ack) && f.Description == receipt(p.seq) {
			delay := listed.Sub(p.at)
			lag = max(lag, delay)
			driveEvent(s.ctx, slot.key, dataTag(p.seq), "receipt_seen", " since_schedule=", delay, " snapshot_age=", time.Since(listed))
			close(p.ack)
		}
	}
	switch {
	case lag > 6*time.Second:
		s.limit.Store(max(rawMinFile, s.limit.Load()/2))
	case lag > 0 && lag <= 3*time.Second:
		s.limit.Store(min(rawMaxFile, s.limit.Load()+(256<<10)))
	}
	return complete, nil
}

func (s *rawStream) await(ctx context.Context, ch <-chan struct{}, since time.Time) error {
	for !isClosedChan(ch) {
		left := s.remaining(since)
		if left <= 0 {
			return errors.New("Drive slot made no progress")
		}
		select {
		case <-ch:
		case <-s.pollDone:
			return cmp.Or[error](context.Cause(ctx), errBankClosed)
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(left):
		}
	}
	return ctx.Err()
}

func (s *rawStream) awaitPublishFrontier(ctx context.Context, seq int64, ready time.Time) error {
	if seq < rawPublishWindow {
		return nil
	}
	// The single writer has not reused this slot: the frontier is inside the ring.
	// done requires this exact upload to return and its own receipt to be seen.
	priorSeq := seq - rawPublishWindow
	prior := s.slot(s.local, priorSeq).publication.Load()
	if prior == nil || prior.seq != priorSeq {
		return errors.New("Drive publication frontier lost sequence ", priorSeq)
	}
	if isClosedChan(prior.done) {
		return nil
	}
	key, label := s.slot(s.local, seq).key, dataTag(seq)
	started := time.Now()
	driveEvent(ctx, key, label, "frontier_wait", " prior_seq=", priorSeq, " ready_wait=", started.Sub(ready))
	err := s.await(ctx, prior.done, ready)
	driveEvent(ctx, key, label, "frontier_wait_done", " prior_seq=", priorSeq, " elapsed=", time.Since(started), " ok=", err == nil)
	return err
}

func (s *rawStream) write(buf []byte, tick <-chan time.Time) (err error) {
	ready := time.Now()
	g, ctx := errgroup.WithContext(s.ctx)
	if s.local == clientBank {
		g.Go(func() error { return s.prepare(ctx) })
	}
	defer func() {
		s.failOn(err)
		err = cmp.Or(g.Wait(), err)
	}()
	var seq int64
	stop := s.inputStop.Wait()
	for stop != nil || len(buf) != 0 {
		var input chan []byte
		if stop != nil && len(buf) < int(s.limit.Load()) {
			input = s.input
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case b := <-input:
			if len(buf) == 0 {
				ready = time.Now()
				buf = b // writeUntil already took ownership of this chunk.
			} else {
				buf = append(buf, b...)
			}
			continue
		case <-stop:
			stop = nil
			continue
		case <-tick:
		}
		if s.view.Load().gone {
			return io.ErrClosedPipe
		}
		if len(buf) == 0 {
			continue
		}
		if err := s.awaitPublishFrontier(ctx, seq, ready); err != nil {
			return err
		}
		// The frontier already retired any previous lap of this slot.
		slot := s.slot(s.local, seq)
		limit := int(s.limit.Load())
		n := min(len(buf), limit)
		data := buf[:n:n] // Future appends start after this immutable publication.
		buf = buf[n:]
		label := dataTag(seq)
		p := &publication{seq: seq, at: time.Now(), ack: make(chan struct{}), done: make(chan struct{})}
		slot.publication.Store(p)
		driveEvent(ctx, slot.key, label, "scheduled", " bytes=", len(data), " ready_wait=", p.at.Sub(ready), " backlog_bytes=", len(buf), " pending=", s.pending.Add(1)-1, " segment_limit=", limit)
		g.Go(func() error {
			defer s.pending.Add(-1)
			if p.seq != 0 || s.local == serverBank {
				if err := s.await(ctx, slot.ready, p.at); err != nil {
					return err
				}
			}
			err := s.put(ctx, slot, p.seq, "upload", data, "")
			driveEvent(ctx, slot.key, label, "upload_done", " elapsed=", time.Since(p.at), " ok=", err == nil)
			if err != nil {
				return err
			}
			if err = s.await(ctx, p.ack, p.at); err != nil {
				return err
			}
			s.markProgress()
			close(p.done)
			return nil
		})
		ready = p.at
		seq++
	}
	return nil
}

func (s *rawStream) Close() error {
	<-s.writeDone
	<-s.readDone
	err := context.Cause(s.ctx)
	s.fail(nil)
	<-s.pollDone
	// The listener can collect this bank later if setup was interrupted. Keep
	// its discovery anchor while a late client create may still commit.
	view := s.view.Load()
	if s.local == clientBank {
		return err
	}
	ids := view.expired
	if err == nil && view.ended && !view.gone {
		ids = s.completeIDs(view, 0)
	}
	ctx, cancel := context.WithTimeout(context.Background(), driveReconnectGrace)
	defer cancel()
	return cmp.Or(s.store.deleteBankIDs(ctx, ids, s.anchor(), view.expired != nil), err)
}

func rawMediaType(description string, size int64) string {
	return rawMIME + strings.Replace(description, ":", "-", 1) + "-" + strconv.FormatInt(size, 10)
}

func (f *driveFile) validMedia() bool {
	return f.Size > 0 && f.Size <= rawMaxFile && f.MimeType == rawMediaType(f.Description, f.Size)
}

func (f *driveFile) generation() (int64, bool) {
	kind, number, _ := strings.Cut(f.Description, ":")
	seq, err := strconv.ParseInt(number, 10, 64)
	return seq, (kind == "data" || kind == "pad" || kind == "read") && err == nil && number == strconv.FormatInt(seq, 10)
}

type rawWindowJob struct {
	*rawSlot
	*receiveWindow
	seq    int64
	head   chan struct{}
	body   []byte // Only the GET worker writes, and never rewrites a published prefix.
	pad    bool
	prefix []byte
	done   bool
	err    error
}

// One wakeup is enough: the ordered reader takes a fresh snapshot on promotion
// or progress. Workers can finish across a hole even if the application stalls.
type receiveWindow struct {
	sync.Mutex
	*signal.Notifier
	through int64         // Highest fully verified sequence; never releases an earlier slot.
	paused  chan struct{} // Closed on resume; nil while lookahead is enabled.
}

func (j *rawWindowJob) publish(n int) {
	j.Lock()
	j.prefix = j.body[:n:n]
	j.Unlock()
	if isClosedChan(j.head) {
		j.Signal()
	}
}

func (s *rawStream) readPublications(ctx context.Context) {
	defer close(s.readDone)
	defer close(s.output)
	ctx, cancel := context.WithCancel(ctx)
	var scheduler sync.WaitGroup
	var receipts errgroup.Group
	receipts.SetLimit(rawSlots)
	defer receipts.Wait()
	defer scheduler.Wait()
	defer cancel()

	w := &receiveWindow{Notifier: signal.NewNotifier(), through: -1}
	jobs := make(chan *rawWindowJob, rawPublishWindow-1)
	scheduler.Go(func() { s.scheduleReads(ctx, w, jobs) })
	for job := range jobs {
		close(job.head)
		if err := s.deliverHead(ctx, job); err != nil {
			if ctx.Err() == nil && err != errBankClosed {
				s.fail(err)
			}
			return
		}
		s.markProgress()
		receipts.Go(func() error {
			label := dataTag(job.seq)
			if job.pad {
				label = padTag(job.seq)
			}
			started := time.Now()
			driveEvent(s.ctx, job.key, label, "receipt_start")
			err := s.put(s.ctx, job.rawSlot, job.seq, "receipt", nil, "")
			driveEvent(s.ctx, job.key, label, "receipt_done", " elapsed=", time.Since(started), " ok=", err == nil)
			s.failOn(err)
			return err
		})
	}
}

func (s *rawStream) listsBacklog(view *rawView, seq int64) bool {
	for offset := range rawInitialSlots {
		n := seq + int64(offset)
		if !view.lists(s.slot(s.local.peer(), n).key, strconv.FormatInt(n, 10)) {
			return false
		}
	}
	return true
}

// Starts are clocked independently of delivery. Only setup and recovery catch
// up in a batch; a pending GET keeps its own sequence through retries.
func (s *rawStream) scheduleReads(ctx context.Context, w *receiveWindow, jobs chan<- *rawWindowJob) {
	var reads sync.WaitGroup
	defer reads.Wait()
	defer close(jobs)
	tick := time.NewTicker(rawTick)
	defer tick.Stop()
	initial := max(1, s.initialReads)
	batch := initial
	var seq int64
	var lastView *rawView
	lastProgress := int64(-1)
	unchanged := 0
	const pauseAfterLists = 3
	for ctx.Err() == nil {
		view := s.view.Load()
		freshList := lastView != nil && view != lastView
		w.Lock()
		progress := max(s.inbound.Load(), w.through)
		// Ten exact generations in one snapshot take precedence over pausing
		// after unchanged high-water marks. LIST can fill holes below that mark.
		catchUp := freshList && progress-seq+1 >= rawInitialSlots && len(jobs) < cap(jobs) && s.listsBacklog(view, seq)
		stage := ""
		source := ""
		if progress > lastProgress || catchUp {
			switch {
			case catchUp:
				batch, source = rawInitialSlots, "list_backlog"
			case w.paused != nil:
				batch = int(max(1, min(rawInitialSlots, progress+int64(initial)-seq+1)))
				source = "progress"
			}
			if source != "" {
				if w.paused != nil {
					close(w.paused)
					w.paused = nil
				}
				tick.Reset(rawTick)
				stage = "read_rephase"
			}
			lastProgress, unchanged = progress, 0
		} else if freshList {
			unchanged++
			if unchanged == pauseAfterLists {
				w.paused = make(chan struct{})
				stage = "read_pause"
				source = "unchanged_lists"
			}
		}
		paused := w.paused != nil
		w.Unlock()
		lastView = view
		// Keep room for ready data instead of filling the window with reads of
		// unpublished slots. During a pause leave only the direct read eligible.
		last := progress + rawInitialSlots
		if paused {
			last = progress + 1
		}
		batch = int(max(0, min(int64(batch), last-seq+1)))
		if stage != "" {
			driveEvent(ctx, s.slot(s.local.peer(), seq).key, "seq:"+strconv.FormatInt(seq, 10), stage, " visible=", progress, " queued=", len(jobs), " batch=", batch, " source=", source)
		}
		for i := 0; i < batch && len(jobs) < cap(jobs); i++ {
			j := &rawWindowJob{seq: seq, rawSlot: s.slot(s.local.peer(), seq), receiveWindow: w, head: make(chan struct{})}
			jobs <- j // Only this scheduler sends; delivery can only free capacity.
			burst := batch > 1
			reads.Go(func() {
				err := s.readWindowSlot(ctx, j, burst)
				w.Lock()
				j.done, j.err = true, err
				if err == nil {
					w.through = max(w.through, j.seq)
				}
				w.Unlock()
				w.Signal()
			})
			seq++
		}
		batch = 1
		waitContext(ctx, tick.C)
	}
}

func (s *rawStream) deliverHead(ctx context.Context, job *rawWindowJob) error {
	sent := 0
	var gap time.Time
	var reportedOutputWait bool
	for ctx.Err() == nil {
		job.Lock()
		prefix, done, err, through := job.prefix, job.done, job.err, job.through
		job.Unlock()
		if err != nil {
			return err
		}
		if v := s.view.Load(); v.gone || v.ended {
			return errBankClosed
		}
		if len(prefix) > sent {
			if !reportedOutputWait && len(s.output) == cap(s.output) {
				driveEvent(ctx, job.key, dataTag(job.seq), "output_wait", " unsent=", len(prefix)-sent)
				reportedOutputWait = true
			}
			err := sendUntil(ctx, s.output, prefix[sent:], nil, s.closing)
			if err != nil && err != io.ErrClosedPipe {
				return err
			}
			if err == nil && sent == 0 {
				driveEvent(ctx, job.key, dataTag(job.seq), "first_output", " bytes=", len(prefix))
			}
			sent = len(prefix)
			if !gap.IsZero() {
				gap = time.Now()
			}
		}
		if done {
			return ctx.Err()
		}
		var timeout <-chan time.Time
		if through > job.seq {
			if gap.IsZero() {
				gap = time.Now()
				driveEvent(ctx, job.key, "seq:"+strconv.FormatInt(job.seq, 10), "window_head_gap", " verified_ahead=", through-job.seq)
			}
			left := s.remaining(gap)
			if left <= 0 {
				return errors.New("timed out waiting for Drive sequence ", job.seq, " before a verified successor")
			}
			timeout = time.After(left)
		}
		select {
		case <-ctx.Done():
		case <-job.Wait():
		case <-timeout:
		}
	}
	return ctx.Err()
}

func (s *rawStream) readWindowSlot(ctx context.Context, job *rawWindowJob, burst bool) error {
	number := strconv.FormatInt(job.seq, 10)
	label := "seq:" + number
	ctx = traceDrive(ctx, job.key, label, "window_get")
	if job.known() == "" {
		driveEvent(ctx, job.key, label, "window_wait_id")
		if err := waitContext(ctx, job.ready); err != nil {
			return err
		}
	}
	var complete, reportedStale bool
	var failingSince time.Time
	prefix := rawMIME + "data-" + number + "-"
	padPrefix := rawMIME + "pad-" + number + "-"
	read := &mediaRead{window: job.receiveWindow, seq: job.seq, head: job.head, store: s.store, burst: burst}
	read.listed = func() bool {
		return s.view.Load().lists(job.key, number)
	}
	read.consume = func(resp *http.Response) (err error) {
		complete, err = job.receive(resp, prefix, padPrefix)
		return err
	}
	ctx = context.WithValue(ctx, mediaReadKey{}, read)
	target := filesURL + "/" + job.id + "?alt=media&supportsAllDrives=true"
	for ctx.Err() == nil {
		if !isClosedChan(job.head) {
			view := s.view.Load()
			job.Lock()
			resume := job.paused
			job.Unlock()
			// Try a known ID without LIST. Once it returns old media, save the
			// speculative budget for useful reads until this generation is seen.
			if (resume != nil || reportedStale && job.body == nil) && !read.listed() {
				select {
				case <-view.next:
				case <-resume:
				case <-job.head:
				case <-ctx.Done():
					return ctx.Err()
				}
				continue
			}
		}
		started := time.Now()
		before := len(job.prefix)
		_, err := s.store.request(ctx, mediaLane, http.MethodGet, target, "", nil, 0, nil)
		if err == errDriveScope || isAuthError(err) || isPermanentAdapterError(err) {
			return err
		}
		if err == nil && complete {
			label = dataTag(job.seq)
			if job.pad {
				label = padTag(job.seq)
			}
			driveEvent(ctx, job.key, label, "window_verified", " bytes=", len(job.body))
			return nil
		}
		switch {
		case err == nil && before == 0:
			failingSince = time.Time{} // Healthy idle slot.
		case failingSince.IsZero() || len(job.prefix) > before:
			failingSince = time.Now()
		case isClosedChan(job.head) && s.remaining(failingSince) <= 0:
			return errors.New("timed out reading Drive sequence ", job.seq).Base(err)
		}
		if err != nil {
			// A progressing response or a stalled connection with an alternate
			// lane can resume immediately. Back off repeated no-progress errors.
			if len(job.prefix) == before && !(errors.Cause(err) == errStalled && read.stalled != nil) {
				sleepContext(ctx, driveInitialBackoff)
			}
		} else {
			if !reportedStale {
				driveEvent(ctx, job.key, label, "window_stale")
				reportedStale = true
			}
			if left := rawTick - time.Since(started); left > 0 {
				sleepContext(ctx, left)
			}
		}
	}
	return ctx.Err()
}

// A framed prefix can become deliverable on promotion, even while Read is
// blocked. A retry must reproduce it before publishing a suffix.
func (job *rawWindowJob) receive(resp *http.Response, prefix, padPrefix string) (bool, error) {
	mediaType := resp.Header.Get("Content-Type")
	length, pad := strings.CutPrefix(mediaType, padPrefix)
	if !pad {
		var current bool
		length, current = strings.CutPrefix(mediaType, prefix)
		if !current {
			return false, nil // No need to wait for stale media.
		}
	}
	size, err := strconv.ParseInt(length, 10, 64)
	encoding := resp.Header.Get("Content-Encoding")
	if err != nil || size <= 0 || size > rawMaxFile || pad && (size < 100 || size > 1000) || length != strconv.FormatInt(size, 10) ||
		resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Range") != "" ||
		encoding != "" && encoding != "identity" || resp.ContentLength >= 0 && resp.ContentLength != size {
		return false, errDriveScope
	}
	if job.body == nil {
		job.body = make([]byte, size)
		job.pad = pad
	} else if int64(len(job.body)) != size || job.pad != pad {
		return false, errDriveScope
	}
	offset := len(job.prefix)
	if offset > 0 { // A retry needs only a pooled scratch buffer, even for a 2 MiB file.
		replay := buf.New()
		defer replay.Release()
		for expected := range slices.Chunk(job.prefix, buf.Size) {
			replay.Clear()
			if _, err := replay.ReadFullFrom(resp.Body, int32(len(expected))); err != nil {
				return false, err
			}
			if !bytes.Equal(replay.Bytes(), expected) {
				return false, errDriveScope
			}
		}
	}
	for offset < len(job.body) {
		n, err := resp.Body.Read(job.body[offset:min(offset+(32<<10), len(job.body))])
		offset += n
		if !pad && n > 0 && offset < len(job.body) && resp.ContentLength == size {
			job.publish(offset)
		}
		if err != nil && !(err == io.EOF && offset == len(job.body)) {
			return false, err
		}
	}
	var extra [1]byte
	if _, err := io.ReadFull(resp.Body, extra[:]); err != io.EOF {
		return false, cmp.Or[error](err, errDriveScope)
	}
	if !pad {
		job.publish(int(size))
	}
	return true, nil
}
