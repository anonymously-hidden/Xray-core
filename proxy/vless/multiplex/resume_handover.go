package multiplex

// Server-side suspend handover table and live worker registry.
// Lock order: rsMu -> hsMu; liveRegMu is leaf-only.

import (
	"sync"
	"time"
)

type suspendedWorker struct {
	token      [16]byte
	epoch      uint64
	user       string
	sessions   map[uint16]*Session
	active     int
	oldCarrier *carrier
	tx         uint64
	rx         uint64
	tipRx      uint64
	gate       *carrierGate
	done       *tokenDone
	quiesced   <-chan struct{}
	parkedAt   time.Time
	expiresAt  time.Time
	deadline   time.Time
}

func closeParkedSessions(sw *suspendedWorker) {
	if sw == nil {
		return
	}
	if sw.done != nil {
		sw.done.close()
	}
	for _, s := range sw.sessions {
		if s != nil {
			s.abort()
		}
	}
	if sw.oldCarrier != nil {
		XTCPManager.detachCarrier(sw.oldCarrier)
		sw.oldCarrier = nil
	}
	sw.sessions = nil
	sw.active = 0
	sw.gate = nil
}

var (
	hsMu      sync.Mutex
	hsEntries = make(map[[16]byte]*suspendedWorker)
)

const (
	hsMaxEntries   = 1024
	hsTTL          = 10 * time.Second
	hsMaxLifetime  = 60 * time.Second
	hsPerUserQuota = 256
)

func hsPut(token [16]byte, sw *suspendedWorker) {
	hsMu.Lock()
	defer hsMu.Unlock()
	for {
		var oldest [16]byte
		var oldestExp time.Time
		mine, first := 0, true
		for k, v := range hsEntries {
			if v.user != sw.user || k == token {
				continue
			}
			mine++
			if first || v.expiresAt.Before(oldestExp) {
				oldest, oldestExp, first = k, v.expiresAt, false
			}
		}
		if mine < hsPerUserQuota {
			break
		}
		closeParkedSessions(hsEntries[oldest])
		delete(hsEntries, oldest)
	}
	now := time.Now()
	if len(hsEntries) >= hsMaxEntries {
		for k, v := range hsEntries {
			if now.After(v.expiresAt) {
				closeParkedSessions(v)
				delete(hsEntries, k)
			}
		}
		if len(hsEntries) >= hsMaxEntries {
			counts := make(map[string]int, 8)
			for _, v := range hsEntries {
				counts[v.user]++
			}
			var top string
			topN, first := 0, true
			for u, n := range counts {
				if first || n > topN {
					top, topN, first = u, n, false
				}
			}
			var oldest [16]byte
			var oldestExp time.Time
			ofirst := true
			for k, v := range hsEntries {
				if v.user != top {
					continue
				}
				if ofirst || v.expiresAt.Before(oldestExp) {
					oldest, oldestExp, ofirst = k, v.expiresAt, false
				}
			}
			if !ofirst {
				closeParkedSessions(hsEntries[oldest])
				delete(hsEntries, oldest)
			}
		}
		if len(hsEntries) >= hsMaxEntries {
			closeParkedSessions(sw)
			return
		}
	}
	if old, ok := hsEntries[token]; ok {
		closeParkedSessions(old)
	}
	sw.token = token
	if sw.parkedAt.IsZero() {
		sw.parkedAt = now
	}
	if sw.deadline.IsZero() {
		sw.deadline = sw.parkedAt.Add(hsMaxLifetime)
	}
	sw.expiresAt = now.Add(hsTTL)
	if sw.expiresAt.After(sw.deadline) {
		sw.expiresAt = sw.deadline
	}
	hsEntries[token] = sw
	lazyJanitor()
}

func hsTake(token [16]byte) (*suspendedWorker, bool) {
	hsMu.Lock()
	defer hsMu.Unlock()
	sw, ok := hsEntries[token]
	if !ok {
		return nil, false
	}
	delete(hsEntries, token)
	if time.Now().After(sw.expiresAt) {
		closeParkedSessions(sw)
		return nil, false
	}
	return sw, true
}

func hsPeek(token [16]byte) (*suspendedWorker, bool) {
	hsMu.Lock()
	defer hsMu.Unlock()
	sw, ok := hsEntries[token]
	if !ok || time.Now().After(sw.expiresAt) {
		return nil, false
	}
	return sw, true
}

func hsAdopt(token [16]byte, validate func(*suspendedWorker) error) (*suspendedWorker, bool, error) {
	hsMu.Lock()
	defer hsMu.Unlock()
	sw, ok := hsEntries[token]
	if !ok {
		return nil, false, nil
	}
	now := time.Now()
	if now.After(sw.expiresAt) {
		closeParkedSessions(sw)
		delete(hsEntries, token)
		return nil, false, nil
	}
	if err := validate(sw); err != nil {
		sw.expiresAt = now.Add(hsTTL)
		max := sw.deadline
		if max.IsZero() && !sw.parkedAt.IsZero() {
			max = sw.parkedAt.Add(hsMaxLifetime)
		}
		if !max.IsZero() && sw.expiresAt.After(max) {
			sw.expiresAt = max
		}
		return nil, true, err
	}
	delete(hsEntries, token)
	return sw, true, nil
}

func hsPutBack(token [16]byte, sw *suspendedWorker) {
	hsMu.Lock()
	defer hsMu.Unlock()
	if len(hsEntries) >= hsMaxEntries {
		closeParkedSessions(sw)
		return
	}
	if old, ok := hsEntries[token]; ok {
		closeParkedSessions(old)
	}
	sw.expiresAt = time.Now().Add(hsTTL)
	if !sw.deadline.IsZero() && sw.expiresAt.After(sw.deadline) {
		sw.expiresAt = sw.deadline
	}
	hsEntries[token] = sw
}

func sweepExpired() {
	hsMu.Lock()
	defer hsMu.Unlock()
	now := time.Now()
	for k, v := range hsEntries {
		if now.After(v.expiresAt) {
			closeParkedSessions(v)
			delete(hsEntries, k)
		}
	}
}

var janitorOnce sync.Once

func lazyJanitor() {
	janitorOnce.Do(func() {
		go func() {
			t := time.NewTicker(5 * time.Second)
			defer t.Stop()
			for range t.C {
				sweepExpired()
			}
		}()
	})
}

type liveEntry struct {
	w     *ServerWorker
	epoch uint64
	user  string
}

var (
	liveRegMu sync.Mutex
	liveReg   = make(map[[16]byte]liveEntry)
)

func liveRegAdd(token [16]byte, w *ServerWorker, epoch uint64, user string) {
	liveRegMu.Lock()
	defer liveRegMu.Unlock()
	if cur, ok := liveReg[token]; ok && cur.w != w && !cur.w.Closed() {
		if cur.user != user || epoch <= cur.epoch {
			return
		}
	}
	liveReg[token] = liveEntry{w: w, epoch: epoch, user: user}
}

func liveStaleFor(token [16]byte, epoch uint64, user string) *ServerWorker {
	liveRegMu.Lock()
	defer liveRegMu.Unlock()
	cur, ok := liveReg[token]
	if !ok || cur.w == nil || cur.w.Closed() {
		return nil
	}
	if cur.user != user || epoch <= cur.epoch {
		return nil
	}
	return cur.w
}

func liveRegRemove(token [16]byte, w *ServerWorker) {
	liveRegMu.Lock()
	defer liveRegMu.Unlock()
	if cur, ok := liveReg[token]; ok && cur.w == w {
		delete(liveReg, token)
	}
}
