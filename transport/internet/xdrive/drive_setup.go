package xdrive

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

const setupCreateAttemptTimeout = 15 * time.Second

type reservedCreateKey struct{}

var errReservedCreateExists = errors.New("reserved Drive setup ID already exists")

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
	ctx = context.WithValue(ctx, reservedCreateKey{}, true)
	var lastError error
	for range 2 {
		data, err := s.request(ctx, metadataLane, http.MethodPost, target, contentType, body, 4096, nil)
		if err == nil {
			var reply driveFile
			if json.Unmarshal(data, &reply) != nil || reply.ID != file.ID {
				return "", errDriveScope
			}
			return reply.ID, nil
		}
		lastError = err
		if ctx.Err() != nil || isAuthError(err) {
			return "", err
		}
		if errors.Is(err, errReservedCreateExists) {
			break
		}
		var refused rejectedWrite
		if errors.As(err, &refused) {
			return "", err
		}
	}
	var stored driveFile
	query := "?fields=id,name,parents,description,trashed,size,mimeType,properties&supportsAllDrives=true"
	if err := s.getJSON(ctx, filesURL+"/"+url.PathEscape(file.ID)+query, 64<<10, &stored, nil); err != nil {
		if err != errNotFound {
			return "", err
		}
		return "", lastError
	}
	if stored.ID != file.ID || stored.Name != file.Name || stored.Trashed || len(stored.Parents) != 1 ||
		stored.Parents[0] != s.folder || stored.Size < 0 || stored.MimeType != rawMediaType(stored.Description, stored.Size) ||
		(stored.Description != file.Description && !covered(stored)) {
		return "", errDriveScope
	}
	for key, value := range file.Properties {
		if stored.Properties[key] != value {
			return "", errDriveScope
		}
	}
	return stored.ID, nil
}
