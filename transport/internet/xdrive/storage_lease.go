package xdrive

import "sync"

type sessionLease uint8

const (
	clientLease sessionLease = 1 << iota
	serverLease
	cleanupLease = clientLease | serverLease // Collection requires both roles to be free.
)

type storageOwner struct {
	backend
	key      string
	roots    int
	sessions map[string]sessionLease // Protected by sharedMu, along with the root count.
}

func (o *storageOwner) hold(id string, claim sessionLease) bool {
	sharedMu.Lock()
	defer sharedMu.Unlock()
	if o.sessions[id]&claim != 0 {
		return false
	}
	o.sessions[id] |= claim
	return true
}

func (o *storageOwner) release(id string, claim sessionLease) error {
	sharedMu.Lock()
	if id == "" {
		o.roots--
	} else if o.sessions[id] &^= claim; o.sessions[id] == 0 {
		delete(o.sessions, id)
	}
	if o.roots == 0 && len(o.sessions) == 0 {
		delete(shared, o.key)
		sharedMu.Unlock()
		return o.backend.Close()
	}
	sharedMu.Unlock()
	return nil
}

func (o *storageOwner) session(id string, claim sessionLease) (backend, func(), error) {
	if !o.hold(id, claim) {
		return nil, nil, errSessionInUse
	}
	child := o.backend.session()
	return child, sync.OnceFunc(func() {
		child.Close()
		o.release(id, claim)
	}), nil
}
