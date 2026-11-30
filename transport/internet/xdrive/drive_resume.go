package xdrive

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	driveUploadMinSize        = 256 << 10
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
	return errors.As(err, &transportErr) || errors.As(err, &status) &&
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
	for range driveUploadMaxSteps {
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
				if json.Unmarshal(data, &reply) != nil || reply.ID != id {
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
			if probe && errors.Is(err, errNotFound) {
				return "", driveUploadAmbiguity{err}
			}
			var refused rejectedWrite
			if !driveUploadResponseUncertain(err) || !probe && errors.As(err, &refused) {
				return "", err
			}
			unconfirmed = err // Ask the same session what it committed before sending any bytes again.
			continue
		}
		if completed {
			return id, nil
		}
		offset, unconfirmed = next, nil
	}
	if unconfirmed != nil {
		return "", driveUploadAmbiguity{unconfirmed}
	}
	return "", errors.New("Drive resumable upload did not complete within its request bound")
}
