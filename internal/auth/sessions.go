package auth

import (
	"sync"
	"time"
)

// Session is one live browser JWT tracked for shutdown gating.
type Session struct {
	JTI       string
	UserID    string
	Roles     []string
	ExpiresAt time.Time
}

// SessionRegistry tracks live JWTs in memory (jti → session).
type SessionRegistry struct {
	mu   sync.Mutex
	byID map[string]Session
}

// NewSessionRegistry returns an empty live-session map.
func NewSessionRegistry() *SessionRegistry {
	return &SessionRegistry{byID: make(map[string]Session)}
}

// Register records a newly issued session. Expired entries are swept opportunistically.
func (r *SessionRegistry) Register(s Session) {
	if r == nil || s.JTI == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sweepLocked(time.Now().UTC())
	r.byID[s.JTI] = s
}

// Unregister drops a session by jti.
func (r *SessionRegistry) Unregister(jti string) {
	if r == nil || jti == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.byID, jti)
}

// LiveCount returns non-expired sessions (after a sweep).
func (r *SessionRegistry) LiveCount() int {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sweepLocked(time.Now().UTC())
	return len(r.byID)
}

// LiveCountExcluding returns non-expired sessions other than jti.
func (r *SessionRegistry) LiveCountExcluding(jti string) int {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now().UTC()
	r.sweepLocked(now)
	n := 0
	for id := range r.byID {
		if id != jti {
			n++
		}
	}
	return n
}

func (r *SessionRegistry) sweepLocked(now time.Time) {
	for id, s := range r.byID {
		if !s.ExpiresAt.IsZero() && !s.ExpiresAt.After(now) {
			delete(r.byID, id)
		}
	}
}
