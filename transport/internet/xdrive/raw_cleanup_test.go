package xdrive

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

const cleanupTestFolder = "folder-id"
const cleanupTestSession = "e78ca44f0f07132e178fda96329da423"

func cleanupTestFiles(now time.Time) map[string]Entry {
	files := make(map[string]Entry, 2*rawSlots)
	for _, up := range [2]bool{true, false} {
		for i := range rawSlots {
			name := flatten(rawName(cleanupTestSession, up, i))
			description := receipt(int64(i - rawSlots))
			f := &driveFile{ID: fmt.Sprintf("slot-%t-%d", up, i), Name: name,
				Parents: []string{cleanupTestFolder}, Description: description,
				Size: 100, MimeType: rawMediaType(description, 100),
				ModifiedTime: now.Add(-rawIdleTTL).Format(time.RFC3339Nano),
			}
			f.modifiedAge = driveModifiedAge(now, f.ModifiedTime)
			if up && i == 0 {
				f.Properties = map[string]string{"xdriveBank": rawProtocol, rawSetupDone: "1"}
			}
			files[name] = Entry{Name: name, file: f}
		}
	}
	return files
}

func TestDriveModifiedAge(t *testing.T) {
	date := time.Date(2026, time.November, 30, 13, 10, 0, 0, time.UTC)
	tests := []struct {
		name, value string
		served      time.Time
		want        time.Duration
	}{
		{"boundary", date.Add(-time.Minute).Format(time.RFC3339Nano), date, time.Minute},
		{"recent", date.Add(-time.Minute + time.Nanosecond).Format(time.RFC3339Nano), date, time.Minute - time.Nanosecond},
		{"future", date.Add(time.Nanosecond).Format(time.RFC3339Nano), date, 0},
		{"invalid", "not-a-timestamp", date, 0},
		{"missing date", date.Add(-time.Minute).Format(time.RFC3339Nano), time.Time{}, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := driveModifiedAge(tc.served, tc.value); got != tc.want {
				t.Fatalf("age = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestExpiredBankRequiresCompleteScopedIdleSnapshot(t *testing.T) {
	date := time.Date(2026, time.November, 30, 13, 10, 0, 0, time.UTC)
	slot := flatten(rawName(cleanupTestSession, false, 7))
	anchor := flatten(rawName(cleanupTestSession, true, 0))
	tests := []struct {
		name   string
		change func(*rawStream, *rawView)
		want   int
	}{
		{"entire bank exactly a minute old", func(*rawStream, *rawView) {}, 2 * rawSlots},
		{"one recent update", func(_ *rawStream, v *rawView) { v.files[slot].file.modifiedAge-- }, 0},
		{"missing timestamp", func(_ *rawStream, v *rawView) { v.files[slot].file.modifiedAge = 0 }, 0},
		{"incomplete bank", func(_ *rawStream, v *rawView) { delete(v.files, slot) }, 0},
		{"foreign name", func(_ *rawStream, v *rawView) { v.files[slot].file.Name += "-other" }, 0},
		{"foreign folder", func(_ *rawStream, v *rawView) { v.files[slot].file.Parents = []string{"elsewhere"} }, 0},
		{"foreign generation", func(_ *rawStream, v *rawView) {
			f := v.files[slot].file
			f.Description = receipt(8)
			f.MimeType = rawMediaType(f.Description, f.Size)
		}, 0},
		{"duplicate ID", func(_ *rawStream, v *rawView) { v.files[slot].file.ID = v.files[anchor].file.ID }, 0},
		{"wrong anchor", func(s *rawStream, _ *rawView) { s.clientSlot = "unknown" }, 0},
		{"changed adopted ID", func(s *rawStream, _ *rawView) { other := "other"; s.owned[7].Store(&other) }, 0},
		{"setup incomplete", func(_ *rawStream, v *rawView) { delete(v.files[anchor].file.Properties, rawSetupDone) }, 0},
		{"client", func(s *rawStream, _ *rawView) { s.server = false }, 0},
		{"already closing", func(_ *rawStream, v *rawView) { v.ended = true }, 0},
		{"already gone", func(_ *rawStream, v *rawView) { v.gone = true }, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			view := &rawView{files: cleanupTestFiles(date)}
			stream := &rawStream{server: true, session: cleanupTestSession, clientSlot: view.files[anchor].file.ID,
				store: &driveStorage{driveShared: &driveShared{folder: cleanupTestFolder}},
			}
			tc.change(stream, view)
			if got := len(stream.expiredBank(view)); got != tc.want {
				t.Fatalf("expired bank has %d IDs, want %d", got, tc.want)
			}
		})
	}
}

type cleanupTestTransport func(*http.Request) (*http.Response, error)

func (f cleanupTestTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestIdleBankPollClosesAndDeletesExactIDsAnchorLast(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		failMarker, failDelete bool
	}{
		{name: "complete"},
		{name: "close marker refused", failMarker: true},
		{name: "partial deletion", failDelete: true},
	} {
		t.Run(tc.name, func(t *testing.T) { testIdleBankPoll(t, tc.failMarker, tc.failDelete) })
	}
}

func testIdleBankPoll(t *testing.T, failMarker, failDelete bool) {
	t.Helper()
	date := time.Date(2026, time.November, 30, 13, 10, 0, 0, time.UTC)
	files := cleanupTestFiles(date)
	bank := make([]*driveFile, 0, len(files))
	for _, entry := range files {
		bank = append(bank, entry.file)
	}
	anchor := files[flatten(rawName(cleanupTestSession, true, 0))].file.ID
	body, err := json.Marshal(map[string]any{"files": bank})
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var deletes []string
	var lists, markers int
	store := &driveStorage{driveShared: &driveShared{folder: cleanupTestFolder, space: "drive", tokenLock: make(chan struct{}, 1)}}
	store.oauth.Store(&driveToken{AccessToken: "fixture-token", expires: time.Now().Add(time.Hour)})
	store.permits[metadataLane] = make(chan struct{}, 4)
	store.clients[metadataLane] = &http.Client{Transport: cleanupTestTransport(func(r *http.Request) (*http.Response, error) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/drive/v3/files":
			q := r.URL.Query()
			if !strings.Contains(q.Get("q"), "'"+cleanupTestFolder+"' in parents") || !strings.Contains(q.Get("fields"), "modifiedTime,parents") {
				return nil, fmt.Errorf("unscoped age list: %v", q)
			}
			lists++
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Date": {date.Format(http.TimeFormat)}},
				Body: io.NopCloser(strings.NewReader(string(body)))}, nil
		case r.Method == http.MethodPatch && r.URL.Path == "/drive/v3/files/"+anchor:
			var patch driveFile
			if err := json.NewDecoder(r.Body).Decode(&patch); err != nil || patch.Properties[closeProperty(true)] != "1" {
				return nil, fmt.Errorf("invalid server-close marker: %v", err)
			}
			markers++
			if failMarker {
				return &http.Response{StatusCode: http.StatusBadRequest, Body: http.NoBody}, nil
			}
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(fmt.Sprintf(`{"id":%q}`, anchor)))}, nil
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/drive/v3/files/"):
			if markers != 1 {
				return nil, fmt.Errorf("DELETE began before the server-close marker")
			}
			deletes = append(deletes, strings.TrimPrefix(r.URL.Path, "/drive/v3/files/"))
			if failDelete && len(deletes) == 1 {
				return &http.Response{StatusCode: http.StatusForbidden, Body: http.NoBody}, nil
			}
			return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody}, nil
		default:
			return nil, fmt.Errorf("unexpected fixture request: %s %s", r.Method, r.URL.Path)
		}
	})}
	done := make(chan struct{})
	close(done)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream := &rawStream{Conn: baseConn(ctx, nil), server: true, session: cleanupTestSession, clientSlot: anchor,
		store: store, inputStop: make(chan struct{}), writeDone: done, readDone: done, pollDone: make(chan struct{}),
	}
	stream.view.Store(&rawView{changed: make(chan struct{})})
	stream.poll()
	if !stream.view.Load().gone || context.Cause(stream.ctx) != errBankClosed || !isClosedChan(stream.inputStop) {
		t.Fatalf("idle poll did not retire the session: %v", context.Cause(stream.ctx))
	}
	err = stream.Close()
	if lists != 1 || markers != 1 {
		t.Fatalf("cleanup issued %d LIST and %d close-marker requests, want one each", lists, markers)
	}
	if failMarker {
		if err == nil || !strings.Contains(err.Error(), "HTTP 400") || len(deletes) != 0 {
			t.Fatalf("refused close marker returned %v after %d DELETE requests", err, len(deletes))
		}
		return
	}
	if failDelete {
		if err == nil || !strings.Contains(err.Error(), "HTTP 403") || len(deletes) != 2*rawSlots-1 {
			t.Fatalf("partially refused deletion returned %v after %d DELETE requests", err, len(deletes))
		}
		for _, id := range deletes {
			if id == anchor {
				t.Fatal("partial deletion removed the anchor needed for collection")
			}
		}
		return
	}
	if err != errBankClosed {
		t.Fatalf("close = %v, want expired-bank cause", err)
	}
	if lists != 1 || len(deletes) != 2*rawSlots || deletes[len(deletes)-1] != anchor {
		t.Fatalf("cleanup issued %d LIST and %d DELETE requests and must delete the anchor last", lists, len(deletes))
	}
	expected := make(map[string]bool, len(bank))
	for _, file := range bank {
		expected[file.ID] = true
	}
	for _, id := range deletes {
		if !expected[id] {
			t.Fatalf("unexpected or duplicate DELETE for %s", id)
		}
		delete(expected, id)
	}
}
