package xdrive

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/common/dice"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/log"
	"github.com/xtls/xray-core/transport/internet"
	"golang.org/x/sync/errgroup"
)

const (
	flatSeparator       = "~"
	driveMaxInflight    = 64
	driveMaxAttempts    = 8
	driveTimeout        = time.Minute
	driveReconnectGrace = 45 * time.Second
	driveInitialBackoff = 200 * time.Millisecond
	driveMaxBackoff     = 8 * time.Second
	driveLookaheadGap   = 125 * time.Millisecond
	cleanupRetryDelay   = 2 * time.Second
	cleanupSessionPause = time.Second
	filesURL            = "https://www.googleapis.com/drive/v3/files"
	uploadURL           = "https://www.googleapis.com/upload/drive/v3/files"
)

type (
	maxBodyKey   struct{}
	mediaReadKey struct{}
)

type mediaRead struct {
	lane, stalled *connLane // This span's last GET and the lane to skip on its next attempt.
	window        *receiveWindow
	seq           int64
	head          <-chan struct{}
	store         *driveStorage
	burst         bool // The initial GET can use the profile's startup allowance.
	listed        func() bool
	consume       func(*http.Response) error
}

type driveLane int

const (
	metadataLane driveLane = iota
	mediaLane
	laneCount
)

// Mutations use their existing lane as their recovery class. Reads that can
// unblock the ordered window get separate turns at the same pacing gate.
const (
	metadataReadTurn = laneCount + iota
	windowReadTurn
	headReadTurn
	recoveryClassCount
)

type recoveryTurns [recoveryClassCount]chan struct{}

type driveStorage struct {
	*driveShared
	clients [laneCount]*http.Client
	child   bool
}

type driveShared struct {
	folder, space, tokenForm string
	tokenClient              *http.Client
	pools                    [laneCount]*connPool
	permits                  [laneCount]chan struct{}
	windowGets               chan struct{} // Continuous polling must not occupy publication permits.
	headMedia                chan struct{} // reserved HTTP permits, same media pool
	lookahead                lookaheadQueue
	oauth                    atomic.Pointer[driveToken]
	mu                       sync.Mutex
	coolUntil                time.Time
	coolDelay                time.Duration
	nextStart                time.Time // Spaced starts only while recovering from quota pressure.
	nextLookahead            time.Time // Healthy window GET dispatches across sessions of this profile.
	recovery                 atomic.Pointer[recoveryTurns]
	tokenLock                chan struct{}
}

func newDriveStorage(settings *internet.MemoryStreamConfig, config *Config) (*driveStorage, error) {
	if config.RemoteFolder == "" || len(config.Secrets) != 3 || slices.Contains(config.Secrets, "") {
		return nil, errors.New("Drive requires a folder ID, client ID, client secret and refresh token")
	}
	hosts := new(sync.Map)
	client := func(ctx context.Context) *http.Client {
		return newServiceClient(ctx, hosts, settings, driveTimeout, driveMaxInflight)
	}
	mediaConns := cmp.Or(max(config.Xmux.GetMaxConnections().GetTo(), 0), 4)
	s := &driveStorage{driveShared: &driveShared{
		folder: config.RemoteFolder, space: "drive",
		tokenForm: url.Values{
			"client_id": {config.Secrets[0]}, "client_secret": {config.Secrets[1]},
			"refresh_token": {config.Secrets[2]}, "grant_type": {"refresh_token"},
		}.Encode(),
		tokenLock: make(chan struct{}, 1),
		headMedia: make(chan struct{}, min(4, mediaConns)),
	}}
	if s.folder == "appDataFolder" {
		s.space = s.folder
	}
	for i, limit := range [laneCount]int{48, min(driveMaxInflight, max(rawInitialSlots, 4*int(mediaConns)))} {
		s.pools[i] = newConnPool(config.Xmux, [laneCount]int32{0, mediaConns}[i], client)
		s.permits[i] = make(chan struct{}, limit)
	}
	s.windowGets = make(chan struct{}, cap(s.permits[mediaLane]))
	s.tokenClient = client(s.pools[metadataLane].ctx) // Root-owned, independent of session leases.
	s.tokenClient.Timeout, s.tokenClient.CheckRedirect = 30*time.Second, driveRedirect
	return s.openClients(), nil
}

func driveRedirect(req *http.Request, via []*http.Request) error {
	if via[0].Method != http.MethodGet || req.URL.Scheme != "https" || len(via) >= 10 {
		return http.ErrUseLastResponse // Never redirect mutations or refresh forms.
	}
	return nil
}

func (s *driveStorage) openClients() *driveStorage {
	for i, pool := range s.pools {
		s.clients[i] = &http.Client{Transport: &sessionTransport{pool: pool}, CheckRedirect: driveRedirect}
	}
	return s
}

func (s *driveStorage) session() backend {
	return (&driveStorage{driveShared: s.driveShared, child: true}).openClients()
}

func (s *driveStorage) Close() error {
	for i, c := range s.clients {
		c.Transport.(*sessionTransport).Close()
		if !s.child {
			s.pools[i].Close()
		}
	}
	if !s.child {
		s.tokenClient.CloseIdleConnections()
	}
	return nil
}

func flatten(name string) string { return strings.ReplaceAll(name, "/", flatSeparator) }

var driveQueryEscapes = strings.NewReplacer(`\`, `\\`, `'`, `\'`)

type tokenRetry struct{ error }

func (e tokenRetry) Unwrap() error { return e.error }

type authError string

func (e authError) Error() string {
	return "Google rejected the OAuth credentials (" + string(e) + "); create a new refresh token, see the XDRIVE setup guide"
}

func isAuthError(err error) bool {
	_, rejected := err.(authError)
	return rejected
}

type driveToken struct {
	AccessToken string    `json:"access_token"`
	ExpiresIn   int64     `json:"expires_in"`
	ErrorCode   authError `json:"error"`
	err         error
	expires     time.Time
}

func (s *driveStorage) refreshToken(ctx context.Context, token *driveToken) error {
	ctx = context.WithValue(ctx, mediaReadKey{}, (*mediaRead)(nil)) // A stalled media GET cannot shorten an OAuth POST.
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "https://oauth2.googleapis.com/token", strings.NewReader(s.tokenForm))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := s.tokenClient.Do(req)
	if err != nil {
		return tokenRetry{errors.New("failed to refresh the access token").Base(err)}
	}
	defer resp.Body.Close()
	status := resp.StatusCode
	if retryableStatus(status) || status == http.StatusRequestTimeout {
		s.delayRequests(resp.Header) // Honor Retry-After even when the error body is truncated.
		return tokenRetry{errors.New("the token endpoint answered ", status)}
	}

	body, err := readAdapterBody(resp.Body, 1<<20)
	switch {
	case isPermanentAdapterError(err):
		return err
	case err != nil:
		return tokenRetry{errors.New("failed to read the token response").Base(err)}
	case status == http.StatusOK:
		if err := json.Unmarshal(body, token); err != nil {
			return errors.New("failed to parse the token response").Base(err)
		}
		if token.AccessToken == "" || token.ExpiresIn <= 0 || token.ExpiresIn > math.MaxInt64/int64(time.Second) {
			return errors.New("the token endpoint returned an invalid access token or lifetime")
		}
		life := time.Duration(token.ExpiresIn) * time.Second
		token.expires = time.Now().Add(life - min(time.Minute, life/5))
		return nil
	case status == 400 || status == 401 || status == 403:
		if json.Unmarshal(body, token) == nil && slices.Contains([]authError{"invalid_grant", "invalid_client", "unauthorized_client"}, token.ErrorCode) {
			return token.ErrorCode
		}
	}
	return errors.New("the token endpoint answered ", status)
}

func jitter(backoff time.Duration) time.Duration {
	half := backoff / 2 // All callers use positive millisecond-scale delays.
	return half + time.Duration(dice.RollInt63n(int64(half)))
}

func quotaReason(payload []byte) string {
	var parsed struct {
		Error struct {
			Status string
			Errors []struct{ Reason string }
		}
	}
	if json.Unmarshal(payload, &parsed) == nil {
		for _, e := range parsed.Error.Errors {
			if slices.Contains([]string{"rateLimitExceeded", "userRateLimitExceeded", "sharingRateLimitExceeded"}, e.Reason) {
				return e.Reason
			}
		}
		if parsed.Error.Status == "RESOURCE_EXHAUSTED" {
			return parsed.Error.Status
		}
	}
	return ""
}

func retryableStatus(status int) bool {
	return slices.Contains([]int{429, 500, 502, 503, 504}, status)
}

func (s *driveStorage) delayRequests(h http.Header) {
	now := time.Now()
	var retry time.Duration
	if raw := h.Get("Retry-After"); raw != "" && strings.Trim(raw, "0123456789") == "" {
		n, _ := strconv.ParseUint(raw, 10, 64) // overflow saturates before the duration clamp
		retry = time.Duration(min(n, math.MaxInt64/uint64(time.Second))) * time.Second
	} else if until, err := http.ParseTime(raw); err == nil {
		server, _ := http.ParseTime(h.Get("Date"))
		retry = until.Sub(cmp.Or(server, now)) // Prefer Drive's clock to avoid local skew.
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	delay := s.coolUntil.Sub(now)
	if delay <= 0 {
		s.coolDelay = min(30*time.Second, max(2*time.Second, 2*s.pressure(now)))
		delay = jitter(s.coolDelay)
		errors.LogDebug(context.Background(), "xdrive quota pause ", max(delay, retry), "; request spacing ", s.coolDelay/40)
	}
	s.coolUntil = now.Add(max(delay, retry))
	if s.recovery.Load() == nil {
		turns := new(recoveryTurns)
		for i := range turns {
			turns[i] = make(chan struct{}, 1)
		}
		s.recovery.Store(turns)
	}
}

func (s *driveStorage) pressure(now time.Time) time.Duration {
	return s.coolDelay >> max(0, now.Sub(s.coolUntil)/time.Minute) // Halve per quota-free minute under mu.
}

func (s *driveStorage) startDelay(now time.Time) time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	if delay := max(s.coolUntil.Sub(now), s.nextStart.Sub(now)); delay > 0 {
		return delay
	}
	spacing := s.pressure(now) / 40
	s.nextStart = now.Add(spacing)
	if spacing == 0 && s.recovery.Load() != nil {
		s.recovery.Store(nil)
	}
	return 0
}

type lookaheadWaiter struct {
	turn chan struct{}
	read *mediaRead
}

type lookaheadQueue struct {
	sync.Mutex
	waiters []*lookaheadWaiter // Index zero holds the turn until dispatch.
}

func (q *lookaheadQueue) wait(ctx context.Context, read *mediaRead) func() {
	if read == nil || ctx.Err() != nil || isClosedChan(read.head) {
		return nil
	}
	w := &lookaheadWaiter{turn: make(chan struct{}), read: read}
	q.Lock()
	q.waiters = append(q.waiters, w)
	if len(q.waiters) == 1 {
		close(w.turn)
	}
	q.Unlock()
	release := func() {
		q.Lock()
		defer q.Unlock()
		i := slices.Index(q.waiters, w)
		q.waiters = slices.Delete(q.waiters, i, i+1)
		if i == 0 && len(q.waiters) > 0 {
			// Pick the first window with listed data, then prefer its earliest
			// sequence without changing that window's place in line.
			next := slices.IndexFunc(q.waiters, func(w *lookaheadWaiter) bool {
				return w.read.listed != nil && w.read.listed()
			})
			if next < 0 {
				next = 0
			} else if window := q.waiters[next].read.window; window != nil {
				earliest := next
				for i := next + 1; i < len(q.waiters); i++ {
					r := q.waiters[i].read
					if r.window == window && r.seq < q.waiters[earliest].read.seq && r.listed != nil && r.listed() {
						earliest = i
					}
				}
				q.waiters[next], q.waiters[earliest] = q.waiters[earliest], q.waiters[next]
			}
			owner := q.waiters[next]
			copy(q.waiters[1:next+1], q.waiters[:next])
			q.waiters[0] = owner
			close(owner.turn)
		}
	}
	select {
	case <-w.turn:
		return release
	case <-read.head:
	case <-ctx.Done():
	}
	release()
	return nil
}

func (s *driveStorage) lookaheadDelay(stream *mediaRead, now time.Time, dispatch bool) time.Duration {
	if stream == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if isClosedChan(stream.head) || s.pressure(now)/40 != 0 {
		return 0 // The ordered head bypasses this budget. Recovery has its own pacing.
	}
	earliest := s.nextLookahead
	if stream.burst {
		earliest = earliest.Add(-(rawInitialSlots - 2) * driveLookaheadGap)
	}
	if delay := earliest.Sub(now); delay > 0 {
		return delay
	}
	if dispatch {
		if s.nextLookahead.Before(now) {
			s.nextLookahead = now
		}
		s.nextLookahead = s.nextLookahead.Add(driveLookaheadGap)
	}
	return 0
}

func (s *driveStorage) waitLookahead(ctx context.Context, stream *mediaRead) error {
	for {
		delay := s.lookaheadDelay(stream, time.Now(), false)
		if delay == 0 {
			return ctx.Err()
		}
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-stream.head:
		case <-ctx.Done():
		}
		timer.Stop()
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

func multipartBody(metadata, data []byte, mediaType string) (net.Buffers, string) {
	for {
		boundary := rand.Text()
		if bytes.Contains(metadata, []byte(boundary)) || bytes.Contains(data, []byte(boundary)) {
			continue
		}
		return net.Buffers{
			[]byte("--" + boundary + "\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n"), metadata,
			[]byte("\r\n--" + boundary + "\r\nContent-Type: " + mediaType + "\r\n\r\n"),
			data, []byte("\r\n--" + boundary + "--\r\n"),
		}, "multipart/related; boundary=" + boundary
	}
}

func (s *driveStorage) admit(ctx context.Context) (*driveToken, error) {
	if err := sendUntil(ctx, s.tokenLock, struct{}{}, nil, nil); err != nil {
		return nil, err
	}
	defer func() { <-s.tokenLock }()
	for ctx.Err() == nil {
		if delay := s.startDelay(time.Now()); delay > 0 {
			sleepContext(ctx, delay)
			continue
		}
		if cached := s.oauth.Load(); cached != nil && (isAuthError(cached.err) || time.Now().Before(cached.expires)) {
			return cached, cached.err
		}
		var token driveToken
		if err := s.refreshToken(ctx, &token); err != nil {
			if ctx.Err() == nil {
				s.oauth.Store(&driveToken{err: err, expires: time.Now().Add(time.Second)})
			}
			return nil, err
		}
		s.oauth.Store(&token) // Refresh used this admission; recheck the token at dispatch.
	}
	return nil, ctx.Err()
}

func waitContext[T any](ctx context.Context, ready <-chan T) error {
	select {
	case <-ctx.Done():
	case <-ready:
	}
	return ctx.Err()
}

func sleepContext(ctx context.Context, d time.Duration) error { return waitContext(ctx, time.After(d)) }

func (s *driveStorage) cooling() bool { return s.sinceCooldown(time.Time{}) < 0 }

func (s *driveStorage) sinceCooldown(last time.Time) time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return min(time.Since(last), time.Since(s.coolUntil))
}

var (
	errSessionInUse    = errors.New("session is live or already being collected")
	errDriveScope      = errors.New("unexpected Drive slot identity or metadata")
	errLookaheadBudget = errors.New("Drive lookahead request start was taken by another waiter")
)

type driveClock struct{ served, observed time.Time } // Drive and local times at header arrival.

type drivePollClock struct {
	at   time.Time
	boot time.Duration
}

func driveBootTime() time.Duration {
	if runtime.GOOS != "linux" {
		return 0
	}
	data, err := os.ReadFile("/proc/uptime")
	if err != nil {
		return 0
	}
	// The first field includes suspended time, unlike the monotonic clock.
	var seconds float64
	if _, err := fmt.Sscan(string(data), &seconds); err != nil {
		return 0
	}
	return time.Duration(seconds * float64(time.Second))
}

func (c *drivePollClock) sample(ctx context.Context, slot string, now time.Time) {
	boot := driveBootTime()
	if !c.at.IsZero() {
		elapsed := now.Sub(c.at)
		wall := now.Round(0).Sub(c.at.Round(0))
		gap := wall - elapsed
		if gap >= 500*time.Millisecond || gap <= -500*time.Millisecond {
			var bootElapsed any = "-"
			if c.boot != 0 && boot != 0 {
				bootElapsed = boot - c.boot
			}
			driveEvent(ctx, slot, "", "clock_gap", " since=", c.at.UTC().Format(time.RFC3339Nano),
				" wall_elapsed=", wall, " mono_elapsed=", elapsed, " boot_elapsed=", bootElapsed, " wall_gap=", gap)
		}
	}
	c.at, c.boot = now, boot
}

type (
	driveTraceKey struct{}
	driveTrace    struct{ slot, publication, op string }
)

var driveRequestID atomic.Uint64

type driveAdmission struct {
	lookahead, permits, oauth time.Duration
	rechecks                  int
}

type driveWireTrace struct {
	sync.Mutex
	conn, sent, firstByte time.Time
	reused                bool
	connection            uint64
	acquisitions          int
}

func (t *driveWireTrace) hooks() *httptrace.ClientTrace {
	return &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			conn := info.Conn
			if tlsConn, ok := conn.(interface{ NetConn() net.Conn }); ok {
				conn = tlsConn.NetConn()
			}
			t.Lock()
			t.conn, t.reused = time.Now(), info.Reused
			t.sent, t.firstByte = time.Time{}, time.Time{}
			t.connection = 0
			if tcp, ok := conn.(*ctxConn); ok {
				t.connection = tcp.id
			}
			t.acquisitions++
			t.Unlock()
		},
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			if info.Err == nil {
				t.Lock()
				t.sent = time.Now()
				t.Unlock()
			}
		},
		GotFirstResponseByte: func() {
			t.Lock()
			t.firstByte = time.Now()
			t.Unlock()
		},
	}
}

func (t *driveWireTrace) fields(dispatch time.Time) []any {
	t.Lock()
	defer t.Unlock()
	offset := func(at time.Time) any {
		if at.IsZero() {
			return "-"
		}
		return at.Sub(dispatch)
	}
	var reused any = "-"
	if !t.conn.IsZero() {
		reused = t.reused
	}
	var connection any = "-"
	if t.connection != 0 {
		connection = t.connection
	}
	return []any{
		" conn_after=", offset(t.conn), " reused=", reused, " sent_after=", offset(t.sent), " first_byte_after=", offset(t.firstByte),
		" conn_id=", connection, " conn_acquisitions=", t.acquisitions,
	}
}

// Only report the protocol tag. An arbitrary provider header is not log data.
func driveMediaTag(contentType string) string {
	if label, ok := strings.CutPrefix(contentType, rawMIME); ok {
		if split := strings.LastIndexByte(label, '-'); split >= 0 {
			f := driveFile{Description: strings.Replace(label[:split], "-", ":", 1)}
			if _, valid := f.generation(); valid {
				return f.Description
			}
		}
	}
	return "-"
}

func driveEvent(ctx context.Context, slot, publication, stage string, fields ...any) {
	if log.GetSeverity() >= log.Severity_Debug {
		msg := []any{"xdrive timing slot=", slot, " pub=", publication, " stage=", stage, " at=", time.Now().UTC().Format(time.RFC3339Nano)}
		errors.LogDebug(ctx, append(msg, fields...)...)
	}
}

func traceDrive(ctx context.Context, slot, publication, op string) context.Context {
	if log.GetSeverity() < log.Severity_Debug {
		return ctx
	}
	return context.WithValue(ctx, driveTraceKey{}, driveTrace{slot, publication, op})
}

// Only one waiter per class can reach admit during recovery. Taking its turn
// before the HTTP permit leaves room for other classes sharing that permit pool.
func (s *driveStorage) startPermits(ctx context.Context, lane driveLane, read bool, stream *mediaRead) (permit, turn chan struct{}, err error) {
	for ctx.Err() == nil {
		permit, turn = s.permits[lane], nil
		class := lane
		var promote <-chan struct{}
		switch {
		case stream != nil && isClosedChan(stream.head):
			permit, class = s.headMedia, headReadTurn
		case stream != nil:
			permit, class, promote = s.windowGets, windowReadTurn, stream.head
		case read && lane == metadataLane:
			class = metadataReadTurn
		}
		turns := s.recovery.Load()
		if turns != nil {
			turn = turns[class]
			if sendUntil(ctx, turn, struct{}{}, promote, nil) != nil {
				continue
			}
		}
		if sendUntil(ctx, permit, struct{}{}, promote, nil) == nil {
			if turns == s.recovery.Load() {
				return permit, turn, nil
			}
			<-permit // Recovery changed while this request waited for HTTP capacity.
		}
		if turn != nil {
			<-turn
		}
	}
	return nil, nil, ctx.Err()
}

func (s *driveStorage) request(ctx context.Context, lane driveLane, method, target, contentType string, body net.Buffers, limit int64, clock *driveClock) ([]byte, error) {
	return s.requestWithUpload(ctx, lane, method, target, contentType, body, limit, clock, nil)
}

func (s *driveStorage) requestWithUpload(ctx context.Context, lane driveLane, method, target, contentType string, body net.Buffers, limit int64, clock *driveClock, upload *driveUploadRequest) (data []byte, err error) {
	read := method == http.MethodGet
	stream, _ := ctx.Value(mediaReadKey{}).(*mediaRead)
	createAttempts, _ := ctx.Value(reservedCreateKey{}).(*int)
	unauthorized := 0
	dispatched := false
	trace, tracing := ctx.Value(driveTraceKey{}).(driveTrace)
	if read && (trace.op == "upload" || trace.op == "receipt" || trace.op == "setup") {
		trace.op = "confirm"
	}
	send := func(queued time.Time, attempt int, waits *driveAdmission) (retry bool, sendErr error) {
		dispatched = false
		beforeLookahead := time.Now()
		releaseLookahead := s.lookahead.wait(ctx, stream)
		defer func() {
			if releaseLookahead != nil {
				releaseLookahead()
			}
		}()
		if err := s.waitLookahead(ctx, stream); err != nil {
			return false, err
		}
		beforePermit := time.Now()
		waits.lookahead += beforePermit.Sub(beforeLookahead)
		permit, turn, err := s.startPermits(ctx, lane, read, stream)
		waits.permits += time.Since(beforePermit)
		if err != nil {
			return false, err
		}
		defer func() { <-permit }()
		beforeToken := time.Now()
		token, err := s.admit(ctx)
		waits.oauth += time.Since(beforeToken)
		if turn != nil {
			<-turn // The next start can queue while this HTTP response is in flight.
		}
		if err != nil {
			if tracing {
				driveEvent(ctx, trace.slot, trace.publication, "admit_failed", " op=", trace.op, " attempt=", attempt, " admit=", time.Since(queued))
			}
			_, retry := err.(tokenRetry) // No file request has been sent yet.
			return retry, err
		}
		requestCtx := ctx
		// The transport already watches progress on payload PUTs. Only a status
		// probe or reserved create needs a fixed per-attempt deadline.
		if upload != nil && method == http.MethodPut && len(body) == 0 || createAttempts != nil {
			timeout := setupCreateAttemptTimeout
			if upload != nil {
				timeout = driveUploadAttemptTimeout
			}
			var cancel context.CancelFunc
			requestCtx, cancel = context.WithTimeout(ctx, timeout)
			defer cancel()
		}
		req, err := http.NewRequestWithContext(requestCtx, method, target, nil)
		if err != nil {
			if upload != nil {
				return false, errDriveScope
			}
			return false, err
		}
		if upload != nil && len(upload.headers) != 0 {
			req.Header = upload.headers.Clone()
		}
		req.Header.Set("Authorization", "Bearer "+token.AccessToken)
		if stream != nil {
			req.Header.Set("Accept-Encoding", "identity")
		} else if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		if len(body) != 0 {
			parts := slices.Clone(body) // Retry with a fresh cursor over the immutable media.
			req.Body = io.NopCloser(&parts)
			for _, part := range body {
				req.ContentLength += int64(len(part))
			}
		}
		dispatch := time.Now()
		if s.lookaheadDelay(stream, dispatch, true) > 0 {
			waits.rechecks++
			return false, errLookaheadBudget
		}
		if releaseLookahead != nil {
			releaseLookahead() // Only admission is ordered; responses may overlap.
			releaseLookahead = nil
		}
		if stream != nil {
			stream.burst = false
		}
		if createAttempts != nil {
			*createAttempts -= 1
		}
		dispatched = true
		var wire *driveWireTrace
		var requestID uint64
		head := stream != nil && isClosedChan(stream.head)
		listed := tracing && stream != nil && stream.listed != nil && stream.listed()
		if tracing {
			wire = new(driveWireTrace)
			req = req.WithContext(httptrace.WithClientTrace(req.Context(), wire.hooks()))
			requestID = driveRequestID.Add(1)
			if upload != nil || trace.op == "upload" || trace.op == "setup" || trace.op == "window_get" {
				driveEvent(ctx, trace.slot, trace.publication, "http_dispatch", " op=", trace.op, " method=", method,
					" attempt=", attempt, " admit=", dispatch.Sub(queued), " request=", requestID)
			}
		}
		resp, err := s.clients[lane].Do(req)
		if tracing {
			returned := time.Now()
			status := 0
			proto := "-"
			if resp != nil {
				status = resp.StatusCode
				proto = resp.Proto
			}
			defer func() {
				finished := time.Now()
				elapsed := finished.Sub(queued)
				wallGap := finished.Round(0).Sub(queued.Round(0)) - elapsed
				clockJump := wallGap >= 500*time.Millisecond || wallGap <= -500*time.Millisecond
				if trace.op != "list" && trace.op != "setup" || sendErr != nil || elapsed >= time.Second || clockJump {
					fields := []any{
						" op=", trace.op, " method=", method, " attempt=", attempt, " status=", status,
						" admit=", dispatch.Sub(queued), " headers=", returned.Sub(dispatch), " consume=", finished.Sub(returned),
						" ok=", sendErr == nil, " proto=", proto, " request=", requestID, " dispatch_at=", dispatch.UTC().Format(time.RFC3339Nano),
						" lookahead_wait=", waits.lookahead, " permit_wait=", waits.permits, " oauth_gate_wait=", waits.oauth, " rechecks=", waits.rechecks,
					}
					fields = append(fields, wire.fields(dispatch)...)
					if stream != nil {
						media := "-"
						if resp != nil {
							media = driveMediaTag(resp.Header.Get("Content-Type"))
						}
						fields = append(fields, " head=", head, " listed=", listed, " media=", media)
					}
					if clockJump {
						fields = append(fields, " wall_gap=", wallGap)
					}
					driveEvent(ctx, trace.slot, trace.publication, "http", fields...)
				}
			}()
		}
		if err != nil {
			// A failed dial never sent the mutation. Once connected, an ambiguous write needs readback.
			dial, ok := stderrors.AsType[*net.OpError](err)
			retry := read && errors.Cause(err) != errSessionClosed || ok && dial.Op == "dial"
			if upload != nil {
				err = driveUploadTransportError{err}
			}
			return retry, err
		}
		defer resp.Body.Close()
		status := resp.StatusCode
		if upload != nil && (status == http.StatusOK || status == http.StatusCreated || status == http.StatusPermanentRedirect) {
			return false, upload.receive(resp)
		}
		switch success := status/100 == 2; {
		case success && upload != nil:
			return false, errDriveScope
		case success && stream != nil:
			return false, stream.consume(resp)
		case success:
			if clock != nil {
				clock.observed = time.Now()
				clock.served, _ = http.ParseTime(resp.Header.Get("Date"))
			}
			data, err = readAdapterBody(resp.Body, limit)
			return read && !isPermanentAdapterError(err), err // Only a buffered GET can discard a partial read.
		case status == 429 || status == 503 && resp.Header.Get("Retry-After") != "":
			s.delayRequests(resp.Header) // Other lanes must not wait for this error body to finish.
			if upload != nil {
				return status == http.StatusTooManyRequests, driveUploadStatus(status)
			}
			return read || status == 429, fmt.Errorf("Drive %s: HTTP %d", method, status)
		}
		detail, bodyErr := readAdapterBody(resp.Body, 8192)
		if status == http.StatusForbidden && bodyErr == nil {
			if reason := quotaReason(detail); reason != "" {
				s.delayRequests(resp.Header)
				return true, fmt.Errorf("Drive %s: HTTP 403: %s", method, reason)
			}
		}
		switch status {
		case http.StatusConflict:
			if createAttempts != nil {
				return false, errReservedCreateExists
			}
		case http.StatusUnauthorized:
			s.oauth.CompareAndSwap(token, nil) // A late 401 cannot invalidate a newer refresh.
			unauthorized++
			return unauthorized == 1, authError("401")
		case http.StatusNotFound:
			return false, errNotFound
		}
		if upload != nil {
			return false, driveUploadStatus(status) // Do not surface a session URI supplied in a provider error body.
		}
		err = fmt.Errorf("Drive %s: HTTP %d: %s", method, status, detail)
		if read && status == http.StatusForbidden {
			if bodyErr != nil && !isPermanentAdapterError(bodyErr) {
				return true, err // An interrupted error body may have omitted a quota reason.
			}
			return false, permanentAdapterError(err)
		}
		if !read && (status == 400 || status == 403 || status == 413) {
			return false, rejectedWrite{err}
		}
		return read && retryableStatus(status), err
	}
	for attempt := 1; ; attempt++ {
		queued := time.Now()
		var waits driveAdmission
		var retry bool
		var err error
		for {
			retry, err = send(queued, attempt, &waits)
			if err != errLookaheadBudget {
				break
			}
		}
		if stream != nil && errors.Cause(err) == errStalled {
			stream.stalled = stream.lane
			return nil, err // Resume from the first undelivered byte on another connection.
		}
		if err == nil || !retry || attempt == driveMaxAttempts || ctx.Err() != nil || createAttempts != nil && *createAttempts == 0 {
			if err != nil && !read && (retry || !dispatched) && !isAuthError(err) {
				return nil, rejectedWrite{err}
			}
			return data, err
		}
		errors.LogDebug(ctx, "xdrive request retry ", method, " attempt ", attempt+1, " err ", err)
		if err := sleepContext(ctx, jitter(min(driveMaxBackoff, driveInitialBackoff<<(attempt-1)))); err != nil {
			return data, err
		}
	}
}

type driveFile struct {
	MimeType     string            `json:"mimeType,omitempty"`
	Trashed      bool              `json:"trashed,omitempty"`
	CreatedTime  string            `json:"createdTime,omitempty"`
	ModifiedTime string            `json:"modifiedTime,omitempty"`
	ID           string            `json:"id,omitempty"`
	Name         string            `json:"name,omitempty"`
	Description  string            `json:"description,omitempty"`
	Parents      []string          `json:"parents,omitempty"`
	Size         int64             `json:"size,string,omitempty"`
	Revision     string            `json:"headRevisionId,omitempty"`
	Properties   map[string]string `json:"properties,omitempty"`
	modifiedAge  time.Duration     // Age at the server's LIST observation, zero if unavailable.
	session      string            // Session ID derived from the folder-scoped name.
	created      time.Time         // Discovery time on the local clock, adjusted by Drive's Date.
}

func (s *driveStorage) commitFile(ctx context.Context, id string, f driveFile, payload []byte, gone func() bool, covered func(driveFile) bool) (string, error) {
	method, path := http.MethodPatch, "/"+url.PathEscape(id)
	if f.Name != "" {
		method, path = http.MethodPost, ""
		f.Parents = []string{s.folder}
	}
	if payload != nil {
		f.MimeType = rawMediaType(f.Description, int64(len(payload)))
	}
	md, _ := json.Marshal(f)
	if method == http.MethodPatch && len(payload) >= driveUploadMinSize && strings.HasPrefix(f.Description, "data:") {
		if !driveIDPattern.MatchString(id) {
			return "", errDriveScope
		}
		updated, err := s.commitResumableUpdate(ctx, id, f.MimeType, md, payload)
		var ambiguous driveUploadAmbiguity
		if !stderrors.As(err, &ambiguous) {
			return updated, err
		}
		updated, err = s.confirmFileMutation(ctx, id, f, gone, covered, err)
		if err != nil && ctx.Err() != nil {
			return "", context.Cause(ctx)
		}
		return updated, err
	}
	body := net.Buffers{md}
	path += "?fields=id&supportsAllDrives=true"
	lane, target, typ := metadataLane, filesURL+path, "application/json"
	if payload != nil {
		target = uploadURL + path + "&uploadType=multipart"
		if !strings.HasPrefix(f.Description, "read:") {
			lane = mediaLane
		} // Receipts and initial padding do not queue behind bulk uploads.
		body, typ = multipartBody(md, payload, f.MimeType)
	}
	if method == http.MethodPost && f.ID != "" {
		return s.commitReservedSetup(ctx, target, typ, body, f, covered)
	}
	data, err := s.request(ctx, lane, method, target, typ, body, 4096, nil)
	var reply driveFile
	if err == nil && json.Unmarshal(data, &reply) == nil && driveIDPattern.MatchString(reply.ID) && (id == "" || reply.ID == id) {
		return reply.ID, nil
	}
	return s.confirmFileMutation(ctx, id, f, gone, covered, cmp.Or[error](err, errors.New("unexpected Drive file ID in write response")))
}

func (s *driveStorage) confirmFileMutation(ctx context.Context, id string, f driveFile, gone func() bool, covered func(driveFile) bool, err error) (string, error) {
	if _, refused := err.(rejectedWrite); refused || isAuthError(err) || ctx.Err() != nil {
		return "", err
	}
	start := time.Now() // Read back ambiguous mutations; never replay them.
	for delay := driveInitialBackoff; ; delay = min(2*delay, 2*time.Second) {
		if gone != nil && gone() {
			return id, nil // Session retirement superseded this mutation.
		}
		left := driveReconnectGrace - max(0, s.sinceCooldown(start))
		if left <= 0 || ctx.Err() != nil {
			return "", err
		}
		verify, cancel := context.WithTimeout(ctx, left)
		stored, e := s.metadata(verify, id, f.Name)
		cancel()
		if e == nil {
			same := f.Description != "" && stored.Description == f.Description
			if same || covered != nil && covered(stored) {
				if stored.Trashed || !driveIDPattern.MatchString(stored.ID) || f.Name != "" && stored.Name != f.Name {
					return "", errDriveScope
				}
				if f.MimeType != "" && (!stored.validMedia() || same && stored.MimeType != f.MimeType ||
					len(stored.Parents) != 1 || stored.Parents[0] != s.folder) {
					return "", errDriveScope
				}
				for key, value := range f.Properties {
					if stored.Properties[key] != value {
						return "", errDriveScope
					}
				}
				return stored.ID, nil
			}
			if f.ID != "" {
				return "", errDriveScope // The reserved ID already belongs to a different generation.
			}
		}
		if isAuthError(e) || e == errDriveScope || isPermanentAdapterError(e) {
			return "", e
		}
		sleepContext(ctx, delay)
	}
}

const setupCreateAttemptTimeout = 15 * time.Second

type reservedCreateKey struct{}

var errReservedCreateExists = stderrors.New("reserved Drive setup ID already exists")

func (s *driveStorage) reserveSetupIDs(ctx context.Context, count int) ([]string, error) {
	query := url.Values{"count": {strconv.Itoa(count)}, "space": {s.space}, "type": {"files"}}
	var response struct{ IDs []string }
	if err := s.getJSON(traceDrive(ctx, "", "", "reserve_setup_ids"), filesURL+"/generateIds?"+query.Encode(), 64<<10, &response, nil); err != nil {
		return nil, err
	}
	if len(response.IDs) != count {
		return nil, errDriveScope
	}
	seen := make(map[string]bool, count)
	for _, id := range response.IDs {
		if !driveIDPattern.MatchString(id) || seen[id] {
			return nil, errDriveScope
		}
		seen[id] = true
	}
	return response.IDs, nil
}

// Drive pre-generated IDs make this particular POST safe to repeat. The
// multipart body stays identical and readiness still depends on a committed file.
func (s *driveStorage) commitReservedSetup(ctx context.Context, target, contentType string, body net.Buffers, file driveFile, covered func(driveFile) bool) (string, error) {
	attempts := 2
	create := context.WithValue(ctx, reservedCreateKey{}, &attempts)
	var unconfirmed error
	for attempts > 0 {
		data, err := s.request(create, metadataLane, http.MethodPost, target, contentType, body, 4096, nil)
		if err == nil {
			var reply driveFile
			if json.Unmarshal(data, &reply) == nil && reply.ID != "" {
				if reply.ID != file.ID {
					return "", errDriveScope
				}
				return reply.ID, nil
			}
			unconfirmed = stderrors.New("unusable reserved create response")
			break
		}
		if ctx.Err() != nil || isAuthError(err) {
			return "", err
		}
		var refused rejectedWrite
		if stderrors.As(err, &refused) {
			if unconfirmed == nil {
				return "", err
			}
			break
		}
		unconfirmed = err
		if stderrors.Is(err, errReservedCreateExists) {
			break
		}
	}
	return s.confirmFileMutation(ctx, file.ID, file, nil, covered, unconfirmed)
}

const (
	driveUploadMinSize        = 512 << 10 // Keep sub-segment writes to one request.
	driveUploadAttemptTimeout = 12 * time.Second
	driveUploadMaxSteps       = 8
)

type driveUploadRequest struct {
	headers http.Header
	receive func(*http.Response) error
}

// Go's HTTP errors can contain the resumable session URI, which grants upload access.
type driveUploadTransportError struct{ err error }

func (driveUploadTransportError) Error() string   { return "Drive resumable upload transport error" }
func (e driveUploadTransportError) Unwrap() error { return e.err }

type driveUploadStatus int

func (s driveUploadStatus) Error() string { return fmt.Sprintf("Drive resumable upload: HTTP %d", s) }

// Only an unconfirmed data PUT can leave the file generation ambiguous.
type driveUploadAmbiguity struct{ err error }

func (e driveUploadAmbiguity) Error() string {
	return "Drive resumable completion uncertain: " + e.err.Error()
}
func (e driveUploadAmbiguity) Unwrap() error { return e.err }

func driveUploadTarget(header http.Header, id string) (string, error) {
	locations := header.Values("Location")
	if len(locations) != 1 {
		return "", errDriveScope
	}
	location := locations[0]
	u, err := url.Parse(location)
	if err != nil || u.Scheme != "https" || u.Host != "www.googleapis.com" || u.User != nil ||
		u.Opaque != "" || u.Fragment != "" || u.RawPath != "" || u.Path != "/upload/drive/v3/files/"+id {
		return "", errDriveScope
	}
	query, err := url.ParseQuery(u.RawQuery)
	if err != nil || len(query["upload_id"]) != 1 || query.Get("upload_id") == "" {
		return "", errDriveScope
	}
	if types := query["uploadType"]; len(types) != 0 && (len(types) != 1 || types[0] != "resumable") {
		return "", errDriveScope
	}
	return location, nil // Keep the validated provider URI opaque and unchanged.
}

func driveUploadOffset(header http.Header, size int) (int, error) {
	ranges := header.Values("Range")
	if len(ranges) == 0 {
		return 0, nil
	}
	if len(ranges) != 1 {
		return 0, errDriveScope
	}
	last, ok := strings.CutPrefix(ranges[0], "bytes=0-")
	n, err := strconv.Atoi(last)
	if !ok || err != nil || n < 0 || last != strconv.Itoa(n) || n >= size-1 {
		return 0, errDriveScope
	}
	return n + 1, nil
}

func driveUploadResponseUncertain(err error) bool {
	var transportErr driveUploadTransportError
	var status driveUploadStatus
	return stderrors.As(err, &transportErr) || stderrors.As(err, &status) &&
		(status == http.StatusRequestTimeout || status >= 500 && status <= 599)
}

func (s *driveStorage) commitResumableUpdate(ctx context.Context, id, mediaType string, metadata, payload []byte) (string, error) {
	target := uploadURL + "/" + url.PathEscape(id) + "?fields=id&supportsAllDrives=true&uploadType=resumable"
	var session string
	init := &driveUploadRequest{
		headers: http.Header{
			"X-Upload-Content-Type":   {mediaType},
			"X-Upload-Content-Length": {strconv.Itoa(len(payload))},
		},
		receive: func(resp *http.Response) (err error) {
			if resp.StatusCode != http.StatusOK {
				return errDriveScope
			}
			session, err = driveUploadTarget(resp.Header, id)
			return err
		},
	}
	if _, err := s.requestWithUpload(ctx, mediaLane, http.MethodPatch, target, "application/json; charset=UTF-8",
		net.Buffers{metadata}, 0, nil, init); err != nil {
		return "", err
	}
	offset := 0
	var unconfirmed error
	for stalled := 0; stalled < driveUploadMaxSteps; {
		stalled++
		probe := unconfirmed != nil
		var body net.Buffers
		contentRange := fmt.Sprintf("bytes */%d", len(payload))
		if !probe {
			contentRange = fmt.Sprintf("bytes %d-%d/%d", offset, len(payload)-1, len(payload))
			body = net.Buffers{payload[offset:]}
		}
		var completed bool
		next := offset
		step := &driveUploadRequest{
			headers: http.Header{"Content-Range": {contentRange}},
			receive: func(resp *http.Response) error {
				if len(resp.Header.Values("Location")) != 0 {
					return errDriveScope
				}
				if resp.StatusCode == http.StatusPermanentRedirect {
					var err error
					next, err = driveUploadOffset(resp.Header, len(payload))
					if err != nil || next < offset {
						return errDriveScope
					}
					return nil
				}
				data, err := readAdapterBody(resp.Body, 4096)
				if err != nil {
					return driveUploadTransportError{err}
				}
				var reply driveFile
				if json.Unmarshal(data, &reply) != nil || reply.ID == "" {
					return driveUploadAmbiguity{stderrors.New("unusable resumable completion response")}
				}
				if reply.ID != id {
					return errDriveScope
				}
				completed = true
				return nil
			},
		}
		_, err := s.requestWithUpload(ctx, mediaLane, http.MethodPut, session, mediaType, body, 0, nil, step)
		if err != nil {
			if ctx.Err() != nil {
				return "", context.Cause(ctx)
			}
			if !driveUploadResponseUncertain(err) {
				status, _ := stderrors.AsType[driveUploadStatus](err)
				if probe && !isAuthError(err) && err != errDriveScope && status != http.StatusForbidden {
					err = driveUploadAmbiguity{err}
				}
				return "", err
			}
			if _, refused := stderrors.AsType[rejectedWrite](err); !probe && refused {
				return "", err
			}
			unconfirmed = err // Ask the same session what it committed before sending any bytes again.
			continue
		}
		if completed {
			return id, nil
		}
		if next > offset {
			stalled = 0
		}
		offset, unconfirmed = next, nil
	}
	if unconfirmed != nil {
		return "", driveUploadAmbiguity{unconfirmed}
	}
	return "", stderrors.New("Drive resumable upload did not complete within its request bound")
}

func (s *driveStorage) metadata(ctx context.Context, id, name string) (driveFile, error) {
	if id != "" {
		var f driveFile
		err := s.getJSON(ctx, filesURL+"/"+url.PathEscape(id)+"?fields=id,name,parents,description,trashed,size,mimeType,properties&supportsAllDrives=true", 64<<10, &f, nil)
		if err == nil && f.ID != id {
			return driveFile{}, errDriveScope
		}
		return f, err
	}
	parts := strings.SplitN(name, flatSeparator, 3)
	if len(parts) != 3 {
		return driveFile{}, errDriveScope
	}
	entries, err := s.lookup(ctx, strings.Join(parts[:2], "/"), true) // A lost create needs the scoped media metadata.
	return entries.at(name), err
}

// A definitive refusal or an unsent attempt cannot have changed the file.
type rejectedWrite struct{ error }

func (e rejectedWrite) Unwrap() error { return e.error }

func (s *driveStorage) getJSON(ctx context.Context, target string, limit int64, v any, clock *driveClock) error {
	data, err := s.request(ctx, metadataLane, http.MethodGet, target, "", nil, limit, clock)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, v)
}

func (s *driveStorage) lookup(ctx context.Context, path string, measureAge bool) (driveFiles, error) {
	dir, leaf, hasLeaf := strings.Cut(path, "/")
	discovery := path == sessionsDir
	if !discovery && dir != streamsDir || hasLeaf && !safeSessionID(leaf) {
		return nil, errDriveScope
	}
	if discovery {
		path = streamsDir
	}
	quote := driveQueryEscapes.Replace
	prefix := flatten(path) + flatSeparator
	query := "name contains '" + quote(prefix) + "'"
	fields := "id,name,mimeType"
	if discovery || hasLeaf {
		fields += ",description,properties"
	}
	debugList := hasLeaf && log.GetSeverity() >= log.Severity_Debug
	if discovery || measureAge || debugList {
		fields += ",size"
	}
	if debugList {
		fields += ",headRevisionId"
	}
	if measureAge {
		fields += ",modifiedTime,parents"
	}
	if discovery {
		query += " and properties has { key='xdriveBank' and value='" + rawProtocol + "' }"
		fields += ",createdTime"
	}
	q := url.Values{
		"q":      {"'" + quote(s.folder) + "' in parents and trashed = false and mimeType != 'application/vnd.google-apps.folder' and (" + query + ")"},
		"fields": {"nextPageToken,incompleteSearch,files(" + fields + ")"}, "pageSize": {"1000"}, "spaces": {s.space},
		"supportsAllDrives": {"true"}, "includeItemsFromAllDrives": {"true"},
	}
	entries, seen := make(driveFiles), make(map[string]bool)
	invalidSessions := make(map[string]bool)
	for {
		var clock driveClock
		var page struct {
			Files            []driveFile
			NextPageToken    string
			IncompleteSearch bool
		}
		switch err := s.getJSON(ctx, filesURL+"?"+q.Encode(), 32<<20, &page, &clock); {
		case err != nil:
			return nil, err
		case page.IncompleteSearch || seen[page.NextPageToken]:
			return nil, errors.New("incomplete or repeated Drive listing page")
		case discovery && len(page.Files) != 0 && clock.served.IsZero():
			return nil, errors.New("missing Drive listing date")
		}
		for i := range page.Files {
			f := &page.Files[i]
			rest, under := strings.CutPrefix(f.Name, prefix)
			if !under || f.Trashed || !driveIDPattern.MatchString(f.ID) || f.MimeType == "" || strings.HasPrefix(f.MimeType, "application/vnd.google-apps.") {
				continue
			}
			if measureAge {
				f.modifiedAge = driveModifiedAge(clock.served, f.ModifiedTime)
			}
			f.session, _, _ = strings.Cut(rest, flatSeparator)
			if discovery {
				if !safeSessionID(f.session) || f.Properties["xdriveBank"] != rawProtocol {
					continue
				}
				created, err := time.Parse(time.RFC3339Nano, f.CreatedTime)
				if _, duplicate := entries[f.Name]; duplicate || err != nil {
					invalidSessions[f.session] = true
					continue
				}
				f.created = clock.observed.Add(-max(0, clock.served.Sub(created)))
			} else if !hasLeaf {
				entries[f.session] = f
				continue
			} else if entries[f.Name] != nil {
				return nil, errDriveScope
			}
			entries[f.Name] = f
		}
		if page.NextPageToken == "" {
			if len(invalidSessions) != 0 {
				maps.DeleteFunc(entries, func(_ string, f *driveFile) bool { return invalidSessions[f.session] })
			}
			return entries, nil
		}
		seen[page.NextPageToken] = true
		q.Set("pageToken", page.NextPageToken)
	}
}

func driveModifiedAge(served time.Time, value string) time.Duration {
	modified, err := time.Parse(time.RFC3339Nano, value)
	if err != nil || served.IsZero() || modified.IsZero() || modified.After(served) {
		return 0
	}
	return served.Sub(modified)
}

func (s *driveStorage) List(ctx context.Context, dir string) ([]Entry, error) {
	entries, err := s.lookup(ctx, dir, false)
	var listed []Entry
	for name, f := range entries {
		if dir == sessionsDir {
			if name == rawName(f.session, clientBank, 0) {
				listed = append(listed, Entry{Name: f.session, anchor: f, bank: entries})
			}
		} else if name != "" {
			listed = append(listed, Entry{Name: name})
		}
	}
	return listed, err
}

func (s *driveStorage) deleteID(ctx context.Context, id string) error {
	target := filesURL + "/" + url.PathEscape(id) + "?supportsAllDrives=true"
	_, err := s.request(ctx, metadataLane, http.MethodDelete, target, "", nil, 4096, nil)
	if err == errNotFound {
		return nil
	}
	return err
}

func (s *driveStorage) Delete(ctx context.Context, name string) error {
	session, ok := strings.CutPrefix(name, streamsDir+"/")
	if !ok || !safeSessionID(session) {
		return errDriveScope
	}
	files, err := s.lookup(ctx, name, true)
	if err != nil {
		return err
	}
	bank := newRawBank(session)
	anchor := files.at(bank.slot(clientBank, 0).key)
	if anchor.ID != "" && anchor.Properties["xdriveBank"] != rawProtocol {
		return nil
	}
	marked := anchor.Properties[closedFlag[serverBank]] == "1"
	if anchor.Properties[rawSetupDone] == "1" && len(files) != 2*rawSlots && !marked {
		return nil // A completed, unclosed bank requires all 200 observations.
	}
	return s.deleteBankIDs(ctx, bank.ids(files, s.folder, rawIdleTTL), anchor.ID, !marked)
}

func (s *driveStorage) deleteBankIDs(ctx context.Context, ids map[string]bool, last string, mark bool) error {
	if len(ids) == 0 {
		return nil
	}
	if last != "" && mark {
		if err := s.setFlag(ctx, last, closedFlag[serverBank], nil); err != nil {
			return err
		}
	}
	var deletes errgroup.Group
	deletes.SetLimit(4)
	for id := range ids {
		if id == last {
			continue
		}
		deletes.Go(func() error { return s.deleteID(ctx, id) })
	}
	if err := deletes.Wait(); err != nil || last == "" {
		return err
	}
	return s.deleteID(ctx, last)
}
