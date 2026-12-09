package auth

import (
	"testing"
	"time"
)

func TestSessionRegistryLiveCountExcluding(t *testing.T) {
	t.Parallel()
	r := NewSessionRegistry()
	now := time.Now().UTC()
	r.Register(Session{JTI: "a", UserID: "1", ExpiresAt: now.Add(time.Hour)})
	r.Register(Session{JTI: "b", UserID: "2", ExpiresAt: now.Add(time.Hour)})
	if got := r.LiveCountExcluding("a"); got != 1 {
		t.Fatalf("LiveCountExcluding(a)=%d want 1", got)
	}
	if got := r.LiveCount(); got != 2 {
		t.Fatalf("LiveCount=%d want 2", got)
	}
	r.Unregister("b")
	if got := r.LiveCountExcluding("a"); got != 0 {
		t.Fatalf("LiveCountExcluding(a)=%d want 0", got)
	}
}

func TestSessionRegistrySweepsExpired(t *testing.T) {
	t.Parallel()
	r := NewSessionRegistry()
	now := time.Now().UTC()
	r.Register(Session{JTI: "old", UserID: "1", ExpiresAt: now.Add(-time.Minute)})
	r.Register(Session{JTI: "live", UserID: "2", ExpiresAt: now.Add(time.Hour)})
	if got := r.LiveCount(); got != 1 {
		t.Fatalf("LiveCount=%d want 1", got)
	}
}
