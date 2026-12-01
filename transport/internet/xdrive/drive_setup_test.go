package xdrive

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

type setupRoundTripper func(*http.Request) (*http.Response, error)

func (rt setupRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	return rt(req)
}

func setupResponse(status int, content string) *http.Response {
	return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(content))}
}

func setupTestDrive(transport setupRoundTripper) *driveStorage {
	s := &driveStorage{driveShared: &driveShared{
		folder: "benchmark-parent", space: "drive", tokenLock: make(chan struct{}, 1),
		permits: [laneCount]chan struct{}{make(chan struct{}, 1), make(chan struct{}, 1)},
	}}
	s.oauth.Store(&driveToken{AccessToken: "fixture", expires: time.Now().Add(time.Hour)})
	s.clients[metadataLane] = &http.Client{Transport: transport}
	return s
}

func TestReservedSetupCreate(t *testing.T) {
	for _, test := range []struct {
		name, confirmedParent, confirmedGeneration   string
		committed, denied, wrongMedia, expectSuccess bool
		posts, reads                                 int
	}{
		{name: "lost before commit", expectSuccess: true, posts: 2},
		{
			name: "lost after commit", committed: true, expectSuccess: true, posts: 2, reads: 1,
			confirmedParent: "benchmark-parent", confirmedGeneration: "read:-97",
		},
		{
			name: "conflicting parent", committed: true, posts: 2, reads: 1,
			confirmedParent: "different-parent", confirmedGeneration: "read:-97",
		},
		{
			name: "conflicting generation", committed: true, posts: 2, reads: 1,
			confirmedParent: "benchmark-parent", confirmedGeneration: "read:-98",
		},
		{
			name: "conflicting media", committed: true, wrongMedia: true, posts: 2, reads: 1,
			confirmedParent: "benchmark-parent", confirmedGeneration: "read:-97",
		},
		{name: "permission denied", denied: true, posts: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			file := driveFile{ID: "fixture_reserved_file_123", Name: "streams~session~c~s3", Description: "read:-97"}
			var creates, reads, files int
			var firstBody []byte
			s := setupTestDrive(func(req *http.Request) (*http.Response, error) {
				if req.Method == http.MethodGet {
					reads++
					if req.URL.Path != "/drive/v3/files/"+file.ID {
						t.Fatalf("readback path %s", req.URL.Path)
					}
					found := file
					found.Parents = []string{test.confirmedParent}
					found.Description = test.confirmedGeneration
					found.Size = 1
					if !test.wrongMedia {
						found.MimeType = rawMediaType(found.Description, found.Size)
					}
					data, _ := json.Marshal(found)
					return setupResponse(200, string(data)), nil
				}
				if req.Method != http.MethodPost {
					t.Fatalf("unexpected method %s", req.Method)
				}
				creates++
				body, err := io.ReadAll(req.Body)
				if err != nil {
					t.Fatal(err)
				}
				if creates == 1 {
					firstBody = body
					_, params, err := mime.ParseMediaType(req.Header.Get("Content-Type"))
					if err != nil {
						t.Fatal(err)
					}
					metadata, err := multipart.NewReader(bytes.NewReader(body), params["boundary"]).NextPart()
					if err != nil {
						t.Fatal(err)
					}
					var sent driveFile
					if err := json.NewDecoder(metadata).Decode(&sent); err != nil || sent.ID != file.ID || sent.Name != file.Name ||
						len(sent.Parents) != 1 || sent.Parents[0] != "benchmark-parent" {
						t.Fatalf("unexpected multipart metadata: %+v, %v", sent, err)
					}
					if test.denied {
						return setupResponse(403, `{"error":{"errors":[{"reason":"insufficientFilePermissions"}]}}`), nil
					}
					if test.committed {
						files++
					}
					return nil, io.EOF
				}
				if !bytes.Equal(firstBody, body) {
					t.Fatal("retry changed the immutable multipart body")
				}
				if files != 0 {
					return setupResponse(409, `{}`), nil
				}
				files++
				return setupResponse(200, `{"id":"`+file.ID+`"}`), nil
			})
			id, err := s.commitFile(t.Context(), "", file, []byte{0}, nil, func(driveFile) bool { return false })
			if creates != test.posts || reads != test.reads || files > 1 {
				t.Fatalf("POSTs %d, readbacks %d, files %d", creates, reads, files)
			}
			if test.expectSuccess && (err != nil || id != file.ID || files != 1) {
				t.Fatalf("valid slot not committed: id=%q err=%v files=%d", id, err, files)
			}
			if !test.expectSuccess && (err == nil || id != "") {
				t.Fatalf("invalid slot accepted: id=%q err=%v", id, err)
			}
		})
	}
}

func TestReservedSetupWaitsForCooldownBeforeAttemptTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		file := driveFile{ID: "fixture_reserved_file_124", Name: "streams~session~c~s5", Description: "read:-95"}
		start := time.Now()
		coolUntil := start.Add(setupCreateAttemptTimeout + time.Second)
		var posts int
		s := setupTestDrive(func(req *http.Request) (*http.Response, error) {
			posts++
			if time.Now().Before(coolUntil) {
				t.Fatal("POST was dispatched during quota cooldown")
			}
			if deadline, ok := req.Context().Deadline(); !ok || deadline.Sub(time.Now()) != setupCreateAttemptTimeout {
				t.Fatal("HTTP request did not receive a full attempt budget after admission")
			}
			if posts == 1 {
				<-req.Context().Done()
				return nil, req.Context().Err()
			}
			return setupResponse(200, `{"id":"`+file.ID+`"}`), nil
		})
		s.coolUntil = coolUntil
		id, err := s.commitFile(t.Context(), "", file, []byte{0}, nil, func(driveFile) bool { return false })
		if err != nil || id != file.ID || posts != 2 {
			t.Fatalf("got id=%q err=%v posts=%d", id, err, posts)
		}
	})
}

func TestReservedSetupPreparesBothBanks(t *testing.T) {
	t.Run("all slots", func(t *testing.T) {
		const anchorID = "fixture_anchor"
		bank := newRawBank("fixture")
		if err := bank.slot(clientBank, 0).identify(anchorID, true); err != nil {
			t.Fatal(err)
		}
		ids := make([]string, len(bank)-1)
		created := make(map[string]string, len(ids))
		for i := range ids {
			ids[i] = fmt.Sprintf("fixture_slot_%03d", i)
		}
		generated, flagged := false, false
		s := setupTestDrive(func(req *http.Request) (*http.Response, error) {
			switch req.Method {
			case http.MethodGet:
				if generated || req.URL.Path != "/drive/v3/files/generateIds" || req.URL.Query().Get("count") != fmt.Sprint(len(ids)) {
					return nil, fmt.Errorf("unexpected ID allocation: %s", req.URL)
				}
				generated = true
				data, _ := json.Marshal(map[string][]string{"ids": ids})
				return setupResponse(200, string(data)), nil
			case http.MethodPost:
				_, params, err := mime.ParseMediaType(req.Header.Get("Content-Type"))
				if err != nil {
					return nil, err
				}
				metadata, err := multipart.NewReader(req.Body, params["boundary"]).NextPart()
				if err != nil {
					return nil, err
				}
				var file driveFile
				if err := json.NewDecoder(metadata).Decode(&file); err != nil {
					return nil, err
				}
				if created[file.ID] != "" || file.ID == anchorID || file.Name == bank.slot(clientBank, 0).key {
					return nil, fmt.Errorf("unexpected duplicate or anchor creation: %+v", file)
				}
				created[file.ID] = file.Name
				return setupResponse(200, `{"id":"`+file.ID+`"}`), nil
			case http.MethodPatch:
				var update driveFile
				if err := json.NewDecoder(req.Body).Decode(&update); err != nil {
					return nil, err
				}
				if len(created) != len(ids) || update.Properties[rawSetupDone] != "1" || !strings.HasSuffix(req.URL.Path, "/"+anchorID) {
					return nil, fmt.Errorf("bank marked ready early or on the wrong anchor")
				}
				flagged = true
				return setupResponse(200, `{"id":"`+anchorID+`"}`), nil
			}
			return nil, fmt.Errorf("unexpected method %s", req.Method)
		})
		stream := &rawStream{rawBank: bank, store: s, local: clientBank}
		if err := stream.prepare(t.Context()); err != nil || !generated || !flagged {
			t.Fatalf("bank preparation failed: err=%v reserved=%v ready=%v", err, generated, flagged)
		}
		for i := range bank {
			slot := &bank[i]
			if id := slot.known(); id != anchorID && created[id] != slot.key {
				t.Fatalf("slot %d did not obtain its own committed ID", i)
			}
		}
	})
}
