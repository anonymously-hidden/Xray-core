package xdrive

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/signal/done"
)

func TestRawPublishFrontier(t *testing.T) {
	for _, test := range []struct {
		name   string
		cancel bool
	}{
		{name: "requires exact commit and receipt"},
		{name: "cancellation releases writer", cancel: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			idFor := func(seq int) string { return fmt.Sprintf("frontier-%d", seq) }
			uploads := make(chan string, rawPublishWindow+1)
			releaseOldest := make(chan struct{})
			transport := setupRoundTripper(func(req *http.Request) (*http.Response, error) {
				id := strings.TrimPrefix(req.URL.Path, "/upload/drive/v3/files/")
				if req.Method != http.MethodPatch || !strings.HasPrefix(id, "frontier-") {
					return nil, fmt.Errorf("unexpected request: %s %s", req.Method, req.URL.Path)
				}
				uploads <- id
				if id == idFor(0) {
					select {
					case <-releaseOldest:
					case <-req.Context().Done():
						return nil, req.Context().Err()
					}
				}
				return setupResponse(http.StatusOK, fmt.Sprintf(`{"id":%q}`, id)), nil
			})
			store := setupTestDrive(transport)
			store.permits[mediaLane] = make(chan struct{}, rawPublishWindow)
			store.clients[mediaLane] = &http.Client{Transport: transport}
			stream := &rawStream{
				Conn: baseConn(ctx, nil), rawBank: newRawBank("frontier"), store: store, local: serverBank,
				inputStop: done.New(), input: make(chan []byte), pollDone: make(chan struct{}),
			}
			stream.view.Store(new(rawView))
			stream.limit.Store(rawMinFile)
			stream.through.Store(-1)
			for seq := 0; seq <= rawPublishWindow; seq++ {
				if err := stream.slot(serverBank, int64(seq)).identify(idFor(seq), true); err != nil {
					t.Fatal(err)
				}
			}
			ticks := make(chan time.Time)
			written := make(chan error, 1)
			go func() { written <- stream.write(nil, ticks) }()
			publish := func() {
				t.Helper()
				select {
				case stream.input <- []byte{1}:
				case <-ctx.Done():
					t.Fatal("writer did not take input")
				}
				select {
				case ticks <- time.Now():
				case <-ctx.Done():
					t.Fatal("writer did not take tick")
				}
			}
			expectUpload := func(seq int) *publication {
				t.Helper()
				select {
				case id := <-uploads:
					if id != idFor(seq) {
						t.Fatalf("got upload %q, want %q", id, idFor(seq))
					}
				case <-ctx.Done():
					t.Fatalf("no upload for sequence %d", seq)
				}
				return stream.slot(serverBank, int64(seq)).publication.Load()
			}
			publish()
			oldest := expectUpload(0)
			for seq := 1; seq < rawPublishWindow; seq++ {
				publish()
				later := expectUpload(seq)
				close(later.ack)
				select {
				case <-later.done:
				case <-ctx.Done():
					t.Fatalf("later publication %d did not finish", seq)
				}
			}
			publish()
			assertBlocked := func() {
				t.Helper()
				select {
				case id := <-uploads:
					t.Fatalf("upload %q crossed the incomplete frontier", id)
				case err := <-written:
					t.Fatalf("writer stopped while frontier was held: %v", err)
				case <-time.After(100 * time.Millisecond):
				}
			}
			assertBlocked()
			var wantErr error
			if test.cancel {
				wantErr = errors.New("test stopped the blocked writer")
				stream.fail(wantErr)
			} else {
				close(oldest.ack)
				assertBlocked()
				close(releaseOldest)
				close(expectUpload(rawPublishWindow).ack)
				stream.inputStop.Close()
			}
			select {
			case err := <-written:
				// The in-flight PATCH may return cancellation through errgroup first.
				canceledUpload := test.cancel && errors.Is(err, context.Canceled) && errors.Is(context.Cause(stream.ctx), wantErr)
				if !errors.Is(err, wantErr) && !canceledUpload {
					t.Fatalf("write returned %v, want %v", err, wantErr)
				}
			case <-ctx.Done():
				t.Fatal("writer did not finish after release or cancellation")
			}
		})
	}
}
