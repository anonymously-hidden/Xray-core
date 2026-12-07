package xdrive

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/signal"
)

func TestACKAdvanceIgnoresStaleFastReadAndDoesNotWaitForSlowRead(t *testing.T) {
	ctx, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	for _, newer := range []int{0, 1} {
		t.Run(fmt.Sprint(newer), func(t *testing.T) {
			ready := make(chan struct{})
			var calls atomic.Int32
			got, err := readACKAdvance(ctx, 46, true, func(ctx context.Context, index int) (slotCredit, error) {
				if index != newer {
					close(ready)
					<-ctx.Done()
					return slotCredit{}, ctx.Err()
				}
				select {
				case <-ready:
				case <-ctx.Done():
					return slotCredit{}, ctx.Err()
				}
				if calls.Add(1) == 1 {
					return slotCredit{Seq: 46}, nil
				}
				return slotCredit{Seq: 59, Rate: 12345}, nil
			})
			if err != nil || got.Seq != 59 || got.Rate != 12345 {
				t.Fatalf("want advancing ACK #59 and its rate, got %+v %v", got, err)
			}
		})
	}
}

type ackTestTransport func(*http.Request) (*http.Response, error)

func (f ackTestTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func ackTestStore(transport ackTestTransport) *driveStorage {
	store := &driveStorage{driveShared: &driveShared{tokenLock: make(chan struct{}, 1)}}
	store.oauth.Store(&driveToken{AccessToken: "fixture", expires: time.Now().Add(time.Minute)})
	client := &http.Client{Transport: transport}
	for i := range store.clients {
		store.clients[i] = client
		store.permits[i] = make(chan struct{}, 2)
	}
	return store
}

func ackTestReply(status int, content string) *http.Response {
	return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(content))}
}

func TestPeriodicCreditReadsBothFilesAndBoundsWait(t *testing.T) {
	for _, fresh := range []bool{true, false} {
		t.Run(fmt.Sprint(fresh), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			primaryOpen := make(chan struct{})
			primaryClosed := make(chan struct{})
			standbySeq := int64(1)
			if fresh {
				standbySeq = 2
			}
			store := ackTestStore(func(req *http.Request) (*http.Response, error) {
				switch req.URL.Path {
				case "/drive/v3/files/primary":
					close(primaryOpen)
					<-req.Context().Done()
					close(primaryClosed)
					return nil, req.Context().Err()
				case "/drive/v3/files/standby":
					select {
					case <-primaryOpen:
					case <-req.Context().Done():
						return nil, req.Context().Err()
					}
					return ackTestReply(200, fmt.Sprintf(`{"description":"{\"s\":%d,\"r\":1000}"}`, standbySeq)), nil
				default:
					return nil, fmt.Errorf("unexpected ACK path %q", req.URL.Path)
				}
			})
			store.pools[mediaLane] = &connPool{lanes: make([]connLane, 1)}
			w := &slotWriter{
				slotDirection: slotDirection{
					Conn: &Conn{ctx: ctx}, store: store,
					table: slotTable{Watermark: "primary", StandbyACK: "standby"},
				},
				through: make([]int64, 64), next: 3, mediaSent: 2 * slotInlineLimit, window: 4 * slotInlineLimit,
			}
			w.acked.Store(1)
			w.through[2] = w.mediaSent
			w.markProgress()
			if !w.waitCredit(slotInlineLimit+1) || w.acked.Load() != standbySeq {
				t.Fatalf("periodic credit = %d, want send admitted with credit %d", w.acked.Load(), standbySeq)
			}
			select {
			case <-primaryClosed:
			default:
				t.Fatal("primary GET was not cleaned up")
			}
		})
	}
}

func TestAmbiguousDataPatchCanBeConfirmedByStandbyACK(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	primaryOpen := make(chan struct{})
	var patches atomic.Int32
	store := ackTestStore(func(req *http.Request) (*http.Response, error) {
		switch {
		case req.Method == http.MethodPatch:
			patches.Add(1)
			return ackTestReply(503, "response unavailable"), nil
		case req.URL.Path == "/drive/v3/files/primary":
			close(primaryOpen)
			<-req.Context().Done()
			return nil, req.Context().Err()
		case req.URL.Path == "/drive/v3/files/standby":
			select {
			case <-primaryOpen:
			case <-req.Context().Done():
				return nil, req.Context().Err()
			}
			return ackTestReply(200, `{"description":"{\"s\":3,\"r\":1000}"}`), nil
		case req.URL.Path == "/drive/v3/files/data":
			<-req.Context().Done() // Exact readback is also slow.
			return nil, req.Context().Err()
		default:
			return nil, fmt.Errorf("unexpected path %q", req.URL.Path)
		}
	})
	w := &slotWriter{slotDirection: slotDirection{
		Conn: &Conn{ctx: ctx}, store: store,
		table: slotTable{Slots: []string{"unused", "data"}, Watermark: "primary", StandbyACK: "standby"},
	}}
	w.acked.Store(2)
	if err := w.writeFrame(ctx, slotFrame{seq: 3, mode: slotInline, data: []byte("frame"), size: 5}); err != nil {
		t.Fatalf("standby ACK did not confirm the original write: %v", err)
	}
	if patches.Load() != 1 {
		t.Fatalf("issued %d mutations, want one", patches.Load())
	}
}

func TestDualACKPublishesNewProgressWhilePrimaryWriteIsOpen(t *testing.T) {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	live, end := context.WithCancelCause(ctx)
	defer end(nil)
	primaryOpen := make(chan struct{})
	releasePrimary := make(chan struct{})
	standbySeq := make(chan int64, 1)
	store := ackTestStore(func(req *http.Request) (*http.Response, error) {
		var metadata driveFile
		if err := json.NewDecoder(req.Body).Decode(&metadata); err != nil {
			return nil, err
		}
		var credit slotCredit
		if err := json.Unmarshal([]byte(metadata.Description), &credit); err != nil {
			return nil, err
		}
		switch metadata.ID {
		case "primary":
			close(primaryOpen)
			select {
			case <-req.Context().Done():
				return nil, req.Context().Err()
			case <-releasePrimary:
			}
		case "standby":
			standbySeq <- credit.Seq
		default:
			return nil, fmt.Errorf("unexpected watermark: %q", metadata.ID)
		}
		return ackTestReply(200, fmt.Sprintf(`{"id":%q}`, metadata.ID)), nil
	})
	reader := &slotReader{
		slotDirection: slotDirection{
			Conn: &Conn{ctx: ctx}, store: store,
			table: slotTable{Slots: make([]string, 64), Watermark: "primary", StandbyACK: "standby", name: "fixture"},
		},
		ack: signal.NewNotifier(),
	}
	reader.credit.Store(&slotCredit{Seq: 46, mediaSeq: 46})
	done := make(chan struct{})
	go func() {
		defer close(done)
		reader.ackLoop(live, make(chan struct{}))
	}()
	defer func() {
		stop()
		<-done
	}()
	select {
	case <-primaryOpen:
	case <-time.After(time.Second):
		t.Fatal("primary ACK did not start")
	}
	reader.credit.Store(&slotCredit{Seq: 59, mediaSeq: 59})
	reader.ack.Signal()
	select {
	case seq := <-standbySeq:
		if seq != 59 {
			t.Fatalf("standby got ACK #%d, want #59", seq)
		}
	case <-time.After(time.Second):
		t.Fatal("new ACK waited behind the open primary PATCH")
	}
	close(releasePrimary)
	end(errSlotPeerEnd)
}

func TestStandbyACKIsBoundToItsDirectionAndCannotAliasASlot(t *testing.T) {
	r := lazyRing("session", 2, []string{"s0", "s1", "w", "w2", "s2", "s3", "w3", "w4", "head"})
	for _, duplicate := range []bool{false, true} {
		if duplicate {
			r.Down.StandbyACK = r.Up.Slots[0]
		}
		b, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		var bound sync.Map
		parsed := decodeRing(b, "session", &bound)
		if duplicate != (parsed == nil) {
			t.Fatalf("duplicate=%t, decoded=%v", duplicate, parsed)
		}
		if !duplicate {
			if name, ok := bound.Load(r.Down.StandbyACK); !ok || name != flatten(downlinkPrefix("session")+"/w2") {
				t.Fatalf("standby watermark bound to %v", name)
			}
		}
	}
}
