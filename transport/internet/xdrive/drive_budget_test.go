package xdrive

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

type budgetDispatch struct {
	path string
	at   time.Time
}

func budgetTestDrive(starts chan<- budgetDispatch) *driveStorage {
	transport := setupRoundTripper(func(req *http.Request) (*http.Response, error) {
		starts <- budgetDispatch{path: req.URL.Path, at: time.Now()}
		return setupResponse(http.StatusOK, ""), nil
	})
	s := setupTestDrive(transport)
	s.clients[mediaLane] = &http.Client{Transport: transport}
	s.windowGets = make(chan struct{}, 10)
	s.headMedia = make(chan struct{}, 4)
	return s
}

func budgetGet(ctx context.Context, s *driveStorage, path string, head <-chan struct{}) error {
	ctx = context.WithValue(ctx, mediaReadKey{}, &mediaRead{
		head: head, store: s, consume: func(*http.Response) error { return nil },
	})
	_, err := s.request(ctx, mediaLane, http.MethodGet, filesURL+"/"+path, "", nil, 1, nil)
	return err
}

func TestLookaheadBudgetAcrossSessionsWithHeadPromotion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		starts := make(chan budgetDispatch, 8)
		root := budgetTestDrive(starts)
		child := &driveStorage{driveShared: root.driveShared, clients: root.clients, child: true}
		other := budgetTestDrive(starts)
		ctx := t.Context()
		if err := budgetGet(ctx, root, "first", make(chan struct{})); err != nil {
			t.Fatal(err)
		}
		base := (<-starts).at
		if err := budgetGet(ctx, other, "other-profile", make(chan struct{})); err != nil {
			t.Fatal(err)
		}
		if got := <-starts; !got.at.Equal(base) {
			t.Fatalf("another profile was delayed by %v", got.at.Sub(base))
		}
		tailDone, promotedDone := make(chan error, 2), make(chan error, 1)
		promote := make(chan struct{})
		go func() { tailDone <- budgetGet(ctx, child, "tail", make(chan struct{})) }()
		go func() { tailDone <- budgetGet(ctx, root, "next-tail", make(chan struct{})) }()
		go func() { promotedDone <- budgetGet(ctx, child, "promoted", promote) }()
		synctest.Wait()
		if len(starts) != 0 || len(root.windowGets) != 0 || len(root.tokenLock) != 0 {
			t.Fatal("waiting tails dispatched or held admission resources")
		}
		close(promote)
		if err := <-promotedDone; err != nil {
			t.Fatal(err)
		}
		if got := <-starts; !got.at.Equal(base) || got.path != "/drive/v3/files/promoted" {
			t.Fatalf("head promotion did not dispatch immediately: %+v", got)
		}
		time.Sleep(driveLookaheadGap - time.Nanosecond)
		synctest.Wait()
		if len(starts) != 0 {
			t.Fatal("unpromoted tail started before the shared budget opened")
		}
		for i := 1; i <= 2; i++ {
			if err := <-tailDone; err != nil {
				t.Fatal(err)
			}
			if got, want := (<-starts).at.Sub(base), time.Duration(i)*driveLookaheadGap; got != want {
				t.Fatalf("tail %d started at %v, want %v", i, got, want)
			}
		}
	})
}

func TestLookaheadBudgetCanceledWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		starts := make(chan budgetDispatch, 4)
		s := budgetTestDrive(starts)
		if err := budgetGet(t.Context(), s, "first", make(chan struct{})); err != nil {
			t.Fatal(err)
		}
		base := (<-starts).at
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- budgetGet(ctx, s, "canceled", make(chan struct{})) }()
		synctest.Wait()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("budget wait error = %v", err)
		}
		if len(starts) != 0 || len(s.windowGets) != 0 || len(s.tokenLock) != 0 || !time.Now().Equal(base) {
			t.Fatal("cancellation dispatched, acquired a permit, or waited for budget expiry")
		}
	})
}

func TestLookaheadBudgetSurfacesForbiddenResponse(t *testing.T) {
	starts := make(chan budgetDispatch, 1)
	s := budgetTestDrive(starts)
	var requests int
	s.clients[mediaLane].Transport = setupRoundTripper(func(req *http.Request) (*http.Response, error) {
		requests++
		return setupResponse(http.StatusForbidden, `{"error":{"errors":[{"reason":"insufficientFilePermissions"}]}}`), nil
	})
	err := budgetGet(t.Context(), s, "forbidden", make(chan struct{}))
	if err == nil || !strings.Contains(err.Error(), "Drive GET: HTTP 403") || requests != 1 {
		t.Fatalf("forbidden response returned %v after %d requests", err, requests)
	}
}

func TestLookaheadBudgetPreservesRetryAfterAndRecoveryPacing(t *testing.T) {
	starts := make(chan budgetDispatch, 4)
	s := budgetTestDrive(starts)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	base := time.Now()
	s.nextLookahead = base.Add(time.Hour)
	s.delayRequests(http.Header{"Retry-After": {"3"}})
	coolUntil := s.coolUntil
	head := make(chan struct{})
	close(head)
	if err := budgetGet(ctx, s, "head", head); err != nil {
		t.Fatal(err)
	}
	if got := <-starts; got.at.Before(coolUntil) {
		t.Fatalf("head waited %v, want at least Retry-After %v", got.at.Sub(base), coolUntil.Sub(base))
	}
	nextStart := s.nextStart
	if err := budgetGet(ctx, s, "tail", make(chan struct{})); err != nil {
		t.Fatal(err)
	}
	if got := <-starts; got.at.Before(nextStart) {
		t.Fatalf("recovering tail started %v before existing paced admission", nextStart.Sub(got.at))
	}
}
