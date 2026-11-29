package xdrive

import (
	"context"
	"strings"
	"sync"
)

type storageOwner struct {
	backend
	key      string
	sessions map[string]int // Under sharedMu: "" counts roots; -1 claims a session for cleanup.
}

func (o *storageOwner) hold(id string, delta int) bool {
	sharedMu.Lock()
	defer sharedMu.Unlock()
	if n := o.sessions[id]; n < 0 || n > 0 && delta < 0 {
		return false
	}
	o.sessions[id] += delta
	return true
}

func (o *storageOwner) release(id string) error {
	sharedMu.Lock()
	if o.sessions[id]--; o.sessions[id] <= 0 {
		delete(o.sessions, id) // Drop the last holder, including an exclusive cleanup (-1).
	}
	if len(o.sessions) == 0 {
		delete(shared, o.key)
		sharedMu.Unlock()
		return o.backend.Close()
	}
	sharedMu.Unlock()
	return nil
}

func (o *storageOwner) session(id string) (backend, func(), error) {
	if !o.hold(id, 1) {
		return nil, nil, errSessionInUse
	}
	child := o.backend.session()
	return child, sync.OnceFunc(func() {
		child.Close()
		o.release(id)
	}), nil
}

func (o *storageOwner) Delete(ctx context.Context, name string) error {
	if id, stream := strings.CutPrefix(name, streamsDir+"/"); stream {
		if !o.hold(id, -1) { // Another listener may still own this session.
			return errSessionInUse
		}
		defer o.release(id)
	}
	return o.backend.Delete(ctx, name)
}
