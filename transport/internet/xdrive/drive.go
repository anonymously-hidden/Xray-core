package xdrive

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"net/url"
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
	driveRequestSpacing = rawTick / 6 // Share each tick between discovery, polling, media, receipts and setup.
	driveInitialBackoff = 200 * time.Millisecond
	driveMaxBackoff     = 8 * time.Second
	cleanupRetryDelay   = 2 * time.Second
	cleanupSessionPause = time.Second
	filesURL            = "https://www.googleapis.com/drive/v3/files"
	uploadURL           = "https://www.googleapis.com/upload/drive/v3/files"
)

type (
	maxBodyKey    struct{}
	mediaHeadKey  struct{} // <-chan struct{}, closed on promotion
	mediaReadKey  struct{}
	spanRescueKey struct{} // Whether the ordered read can switch connections after a stall.
)

type mediaRead struct {
	lane, stalled *connLane // This span's last GET and the lane to skip on its next attempt.
	size          int
	byteRange     string
	consume       func(*http.Response) error
}

type driveLane int

const (
	metadataLane driveLane = iota
	mediaLane
	laneCount
)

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
	headMedia                chan struct{} // reserved HTTP permits, same media pool
	oauth                    atomic.Pointer[driveToken]
	mu                       sync.Mutex
	coolUntil                time.Time
	coolDelay                time.Duration
	tokenLock                chan struct{}
}

var (
	driveStarts    = make(chan struct{}, 1)
	nextDriveStart time.Time // Protected by driveStarts, shared across profiles and reconnects.
)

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
	for i, limit := range [laneCount]int{48, min(driveMaxInflight, 4*int(mediaConns))} {
		s.pools[i] = newConnPool(config.Xmux, [laneCount]int32{0, mediaConns}[i], client)
		s.permits[i] = make(chan struct{}, limit)
	}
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
	ctx = context.WithValue(ctx, spanRescueKey{}, (func() bool)(nil)) // A stalled media span cannot shorten an OAuth POST.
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

func rateLimited(payload []byte) bool {
	type quotaReason struct{ Reason string }
	var parsed struct {
		Error struct {
			Status string
			Errors []quotaReason
		}
	}
	quota := func(item quotaReason) bool {
		return slices.Contains([]string{"rateLimitExceeded", "userRateLimitExceeded", "sharingRateLimitExceeded"}, item.Reason)
	}
	return json.Unmarshal(payload, &parsed) == nil && (parsed.Error.Status == "RESOURCE_EXHAUSTED" || slices.ContainsFunc(parsed.Error.Errors, quota))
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
		errors.LogDebug(context.Background(), "xdrive quota pause ", max(delay, retry), "; request spacing ", driveRequestSpacing+s.coolDelay/40)
	}
	s.coolUntil = now.Add(max(delay, retry))
}

func (s *driveStorage) pressure(now time.Time) time.Duration {
	return s.coolDelay >> max(0, now.Sub(s.coolUntil)/time.Minute) // Halve per quota-free minute under mu.
}

func (s *driveStorage) pace(ctx context.Context) error {
	for {
		if delay := -s.sinceCooldown(time.Time{}); delay > 0 && sleepContext(ctx, delay) != nil {
			return ctx.Err()
		}
		if err := sendUntil(ctx, driveStarts, struct{}{}, nil, nil); err != nil {
			return err
		}
		err := sleepContext(ctx, time.Until(nextDriveStart))
		s.mu.Lock()
		now := time.Now()
		ready := !now.Before(s.coolUntil)
		if ready && err == nil {
			nextDriveStart = now.Add(driveRequestSpacing + s.pressure(now)/40)
		}
		s.mu.Unlock()
		<-driveStarts
		if ready || err != nil {
			return err
		}
	}
}

func multipartBody(metadata, data []byte, mediaType string) ([]byte, string) {
	for {
		boundary := rand.Text()
		body := slices.Concat(
			[]byte("--"+boundary+"\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n"), metadata,
			[]byte("\r\n--"+boundary+"\r\nContent-Type: "+mediaType+"\r\n\r\n"),
			data, []byte("\r\n--"+boundary+"--\r\n"),
		)
		if bytes.Count(body, []byte(boundary)) == 3 { // No collision in metadata, media, or across a tag.
			return body, "multipart/related; boundary=" + boundary
		}
	}
}

func (s *driveStorage) admit(ctx context.Context) (string, error) {
	if err := sendUntil(ctx, s.tokenLock, struct{}{}, nil, nil); err != nil {
		return "", err
	}
	defer func() { <-s.tokenLock }()
	for {
		if err := s.pace(ctx); err != nil {
			return "", err
		}
		if cached := s.oauth.Load(); cached != nil && (isAuthError(cached.err) || time.Now().Before(cached.expires)) {
			return cached.AccessToken, cached.err
		}
		var token driveToken
		if err := s.refreshToken(ctx, &token); err != nil {
			if ctx.Err() == nil {
				s.oauth.Store(&driveToken{err: err, expires: time.Now().Add(time.Second)})
			}
			return "", err
		}
		s.oauth.Store(&token) // Refresh used this admission; recheck the token at dispatch.
	}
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
	errSessionInUse = errors.New("session is live or already being collected")
	errDriveScope   = errors.New("unexpected Drive slot identity or metadata")
	errDriveRange   = errors.New("Drive range not yet available")
	driveStatusErrs = map[int]error{http.StatusNotFound: errNotFound, http.StatusRequestedRangeNotSatisfiable: errDriveRange}
)

type driveClock struct{ served, observed time.Time } // Drive and local times at header arrival.

type (
	driveTraceKey struct{}
	driveTrace    struct{ slot, publication, op string }
)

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

func (s *driveStorage) request(ctx context.Context, lane driveLane, method, target, contentType string, body []byte, limit int64, clock *driveClock) (data []byte, err error) {
	read := method == http.MethodGet
	stream, _ := ctx.Value(mediaReadKey{}).(*mediaRead)
	head, _ := ctx.Value(mediaHeadKey{}).(<-chan struct{})
	permits := s.permits[lane]
	unauthorized := 0
	trace, tracing := ctx.Value(driveTraceKey{}).(driveTrace)
	if read && (trace.op == "upload" || trace.op == "receipt" || trace.op == "setup") {
		trace.op = "confirm"
	}
	send := func(queued time.Time, attempt int) (retry bool, sendErr error) {
		defer func() { <-permits }()
		token, err := s.admit(ctx)
		if err != nil {
			if tracing {
				driveEvent(ctx, trace.slot, trace.publication, "admit_failed", " op=", trace.op, " attempt=", attempt, " admit=", time.Since(queued))
			}
			_, retry := err.(tokenRetry) // No file request has been sent yet.
			return retry, err
		}
		req, err := http.NewRequestWithContext(ctx, method, target, bytes.NewReader(body))
		if err != nil {
			return false, err
		}
		req.Header.Set("Authorization", "Bearer "+token)
		if stream != nil && stream.byteRange != "" {
			req.Header.Set("Range", stream.byteRange)
			req.Header.Set("Accept-Encoding", "identity")
		} else if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		req.GetBody = nil // Reads have no body; never let the transport rewind an upload.
		dispatch := time.Now()
		resp, err := s.clients[lane].Do(req)
		if tracing {
			returned := time.Now()
			status := 0
			if resp != nil {
				status = resp.StatusCode
			}
			defer func() {
				if trace.op != "list" && trace.op != "setup" || sendErr != nil || time.Since(queued) >= time.Second {
					driveEvent(ctx, trace.slot, trace.publication, "http", " op=", trace.op, " method=", method, " attempt=", attempt,
						" status=", status, " admit=", dispatch.Sub(queued), " headers=", returned.Sub(dispatch),
						" consume=", time.Since(returned), " range=", req.Header.Get("Range"), " ok=", sendErr == nil)
				}
			}()
		}
		if err != nil {
			return read && errors.Cause(err) != errSessionClosed, err
		}
		defer resp.Body.Close()
		status := resp.StatusCode
		switch success := status/100 == 2; {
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
			return read || status == 429, fmt.Errorf("Drive %s: HTTP %d", method, status)
		}
		detail, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
		switch {
		case status == http.StatusForbidden && rateLimited(detail):
			s.delayRequests(resp.Header)
			return true, fmt.Errorf("Drive %s: quota rate limit (HTTP 403)", method)
		case status == http.StatusUnauthorized:
			if cached := s.oauth.Load(); cached != nil && cached.AccessToken == token {
				s.oauth.CompareAndSwap(cached, nil)
			}
			unauthorized++
			return unauthorized == 1, authError("401")
		}
		err = fmt.Errorf("Drive %s: HTTP %d: %s", method, status, detail)
		if (method == http.MethodPost || method == http.MethodPatch) && (status == 400 || status == 413) {
			return false, refusedPayload{err}
		}
		return read && retryableStatus(status), cmp.Or(driveStatusErrs[status], err)
	}
	for attempt := 1; ; attempt++ {
		queued := time.Now()
		for isClosedChan(head) || sendUntil(ctx, permits, struct{}{}, head, nil) != nil {
			if err := ctx.Err(); err != nil {
				return data, err
			}
			permits, head = s.headMedia, nil // Promotion also moves waiters out of the ordinary queue.
		}
		retry, err := send(queued, attempt)
		if stream != nil && errors.Cause(err) == errStalled {
			stream.stalled = stream.lane
			return nil, err // Resume from the first undelivered byte on another connection.
		}
		if err == nil || !retry || attempt == driveMaxAttempts || ctx.Err() != nil {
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
}

func (s *driveStorage) writeFile(ctx context.Context, id string, f driveFile, payload []byte, covered func(driveFile) bool) error {
	_, err := s.commitFile(ctx, id, f, payload, covered)
	return err
}

func (s *driveStorage) commitFile(ctx context.Context, id string, f driveFile, payload []byte, covered func(driveFile) bool) (string, error) {
	name := f.Name
	method, path := http.MethodPatch, "/"+url.PathEscape(id)
	if f.Name != "" {
		method, path = http.MethodPost, ""
		f.ID, f.Name = id, flatten(f.Name)
		f.Parents = []string{s.folder}
	}
	if payload != nil {
		f.MimeType = rawMediaType(f.Description, int64(len(payload)))
	}
	md, _ := json.Marshal(f)
	path += "?fields=id&supportsAllDrives=true"
	lane, target, typ := metadataLane, filesURL+path, "application/json"
	if payload != nil {
		target = uploadURL + path + "&uploadType=multipart"
		if !strings.HasPrefix(f.Description, "read:") {
			lane = mediaLane
		} // Receipts and initial padding do not queue behind bulk uploads.
		md, typ = multipartBody(md, payload, f.MimeType)
	}
	data, err := s.request(ctx, lane, method, target, typ, md, 4096, nil)
	var reply driveFile
	if err == nil && json.Unmarshal(data, &reply) == nil && driveIDPattern.MatchString(reply.ID) && (id == "" || reply.ID == id) {
		return reply.ID, nil
	}
	err = cmp.Or[error](err, errors.New("unexpected Drive file ID in write response"))
	if _, refused := err.(refusedPayload); refused || isAuthError(err) || ctx.Err() != nil {
		return "", err
	}
	start := time.Now() // Read back ambiguous mutations; never replay them.
	for delay := driveInitialBackoff; ctx.Err() == nil; delay = min(2*delay, 2*time.Second) {
		left := driveReconnectGrace - max(0, s.sinceCooldown(start))
		if left <= 0 || covered != nil && covered(driveFile{}) {
			break
		}
		verify, cancel := context.WithTimeout(ctx, left)
		stored, e := s.confirmFile(verify, id, name)
		cancel()
		if e == nil && (f.Name == "" || stored.Name == f.Name) {
			exact := f.Description != "" && stored.Description == f.Description
			if exact || covered != nil && covered(stored) {
				return cmp.Or(id, stored.ID), nil
			}
		}
		if isAuthError(e) || sleepContext(ctx, delay) != nil {
			break
		}
	}
	if covered != nil && covered(driveFile{}) {
		return id, nil
	}
	return "", err
}

func (s *driveStorage) confirmFile(ctx context.Context, id, name string) (driveFile, error) {
	if id != "" {
		return s.readFile(ctx, id, "id,name,description,properties")
	}
	parts := strings.SplitN(name, "/", 3)
	if len(parts) < 2 {
		return driveFile{}, errDriveScope
	}
	entries, err := s.lookup(ctx, strings.Join(parts[:2], "/"), false, false) // Resolve a lost create by its unique name.
	if f := entries[flatten(name)].file; f != nil {
		return *f, err
	}
	return driveFile{}, err
}

type refusedPayload struct{ error }

func (s *driveStorage) getJSON(ctx context.Context, target string, limit int64, v any, clock *driveClock) error {
	data, err := s.request(ctx, metadataLane, http.MethodGet, target, "", nil, limit, clock)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, v)
}

func (s *driveStorage) readFile(ctx context.Context, id, fields string) (driveFile, error) {
	var f driveFile
	target := filesURL + "/" + url.PathEscape(id) + "?fields=" + fields + "&supportsAllDrives=true"
	err := s.getJSON(ctx, target, 64<<10, &f, nil)
	return f, err
}

func (s *driveStorage) lookup(ctx context.Context, path string, byID, measureAge bool) (map[string]Entry, error) {
	dir, leaf, hasLeaf := strings.Cut(path, "/")
	discovery := path == sessionsDir
	if !discovery && dir != streamsDir || hasLeaf && !safeSessionID(leaf) || byID && !hasLeaf {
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
		fields += ",description,size,headRevisionId,properties"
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
	entries, seen := make(map[string]Entry), make(map[string]bool)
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
		for _, f := range page.Files {
			rest, under := strings.CutPrefix(f.Name, prefix)
			if !under || f.Trashed || !driveIDPattern.MatchString(f.ID) || f.MimeType == "" || strings.HasPrefix(f.MimeType, "application/vnd.google-apps.") {
				continue
			}
			if measureAge {
				f.modifiedAge = driveModifiedAge(clock.served, f.ModifiedTime)
			}
			name, suffix, _ := strings.Cut(rest, flatSeparator)
			switch {
			case discovery:
				if !safeSessionID(name) || suffix != uplinkDir+"~s0" || f.Properties["xdriveBank"] != rawProtocol {
					continue
				}
				created, err := time.Parse(time.RFC3339Nano, f.CreatedTime)
				if _, duplicate := entries[name]; duplicate || err != nil {
					entries[name] = Entry{} // Keep the name ineligible on subsequent pages.
					continue
				}
				created = clock.observed.Add(-max(0, clock.served.Sub(created)))
				entries[name] = Entry{Name: name, created: created, file: &f}
			case !hasLeaf:
				entries[name] = Entry{Name: name}
			case byID:
				entries[f.ID] = Entry{Name: f.Name, file: &f}
			default:
				if _, duplicate := entries[f.Name]; duplicate {
					return nil, errDriveScope
				}
				entries[f.Name] = Entry{Name: f.Name, file: &f}
			}
		}
		if page.NextPageToken == "" {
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
	entries, err := s.lookup(ctx, dir, false, false)
	maps.DeleteFunc(entries, func(_ string, e Entry) bool { return e.Name == "" })
	return slices.Collect(maps.Values(entries)), err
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
	return s.deleteBank(ctx, name, "")
}

func (s *driveStorage) deleteBank(ctx context.Context, name, last string) error {
	ids, err := s.lookup(ctx, name, true, false)
	if err != nil {
		return err
	}
	return s.deleteBankIDs(ctx, ids, last)
}

func (s *driveStorage) deleteBankIDs(ctx context.Context, ids map[string]Entry, last string) error {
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
