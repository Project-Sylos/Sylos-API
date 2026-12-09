package auth

import (
	"bytes"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// TestLogoutSourceNeverStopsMigrations is a regression guard: logout must not
// couple to migration manager / stop / teardown types. Process shutdown is
// allowed only via an injected requestShutdown callback (apiShutdown).
func TestLogoutSourceNeverStopsMigrations(t *testing.T) {
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	src, err := os.ReadFile(filepath.Join(filepath.Dir(thisFile), "logout.go"))
	if err != nil {
		t.Fatalf("read logout.go: %v", err)
	}

	forbidden := []string{
		"StopMigration",
		"ForceStop",
		"force_stop",
		"corebridge",
		"engineMgr",
		"runtimeByID",
		"migration.Manager",
		"*manager.Manager",
	}
	for _, needle := range forbidden {
		if bytes.Contains(src, []byte(needle)) {
			t.Fatalf("logout.go must not reference %q (logout must not touch migrations)", needle)
		}
	}
	if !bytes.Contains(src, []byte("requestShutdown")) {
		t.Fatal("logout.go should invoke requestShutdown for apiShutdown")
	}

	regSrc, err := os.ReadFile(filepath.Join(filepath.Dir(thisFile), "register.go"))
	if err != nil {
		t.Fatalf("read register.go: %v", err)
	}
	if bytes.Contains(regSrc, []byte("*manager.Manager")) || bytes.Contains(regSrc, []byte("corebridge")) {
		t.Fatal("RegisterProtected must not take a migration manager")
	}
	if !bytes.Contains(regSrc, []byte("requestShutdown func()")) {
		t.Fatal("RegisterProtected should accept requestShutdown func()")
	}
}
