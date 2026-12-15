package daemon

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	librespot "github.com/devgianlu/go-librespot"
)

func TestHashRefresher_NilIsANoop(t *testing.T) {
	t.Parallel()
	// voice.hash_rotate off: drift reports and shutdown still run through it
	var h *hashRefresher
	h.trigger()
	h.stop()
}

func TestHashCacheDirs(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		cfg         Config
		dir, legacy string
	}{
		{
			name:   "state dir with default voice",
			cfg:    Config{StateDir: "/var/lib/mira", Voice: VoiceConfig{ModelDir: "/opt/voice/models"}},
			dir:    "/var/lib/mira",
			legacy: "/opt/voice/cache",
		},
		{
			name:   "model dir with trailing slash",
			cfg:    Config{StateDir: "/var/lib/mira", Voice: VoiceConfig{ModelDir: "/opt/voice/models/"}},
			dir:    "/var/lib/mira",
			legacy: "/opt/voice/cache",
		},
		{
			name:   "voice cache_dir wins",
			cfg:    Config{StateDir: "/var/lib/mira", Voice: VoiceConfig{CacheDir: "/var/local/mira/cache", ModelDir: "/x/models"}},
			dir:    "/var/lib/mira",
			legacy: "/var/local/mira/cache",
		},
		{
			name: "voice fields empty",
			cfg:  Config{StateDir: "/var/lib/mira"},
			dir:  "/var/lib/mira",
		},
		{
			name: "legacy equals state dir",
			cfg:  Config{StateDir: "/var/lib/mira", Voice: VoiceConfig{CacheDir: "/var/lib/mira/"}},
			dir:  "/var/lib/mira",
		},
		{
			name:   "state dir empty",
			cfg:    Config{Voice: VoiceConfig{ModelDir: "/opt/voice/models"}},
			legacy: "/opt/voice/cache",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dir, legacy := hashCacheDirs(&tt.cfg)
			if dir != tt.dir || legacy != tt.legacy {
				t.Errorf("got (%q, %q), want (%q, %q)", dir, legacy, tt.dir, tt.legacy)
			}
		})
	}
}

// captureLogger records Warnf and Debugf lines; other methods panic via the nil embed.
type captureLogger struct {
	librespot.Logger
	mu    sync.Mutex
	warns []string
}

func (l *captureLogger) Warnf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.warns = append(l.warns, fmt.Sprintf(format, args...))
}

func (l *captureLogger) Debugf(string, ...any) {}

func newTestRefresher(t *testing.T, dir, legacy string) (*hashRefresher, *captureLogger) {
	t.Helper()
	log := &captureLogger{}
	app := &App{log: log, hashes: newHashStore()}
	return &hashRefresher{app: app, dir: dir, legacyDir: legacy}, log
}

func seedCacheDir(t *testing.T, dir, op, hash string) []byte {
	t.Helper()
	s := newHashStore()
	s.adopt(map[string]string{op: hash})
	if err := saveHashCacheFile(dir, "web-player.test.js", 4242, s); err != nil {
		t.Fatalf("seed %s: %v", dir, err)
	}
	b, err := os.ReadFile(hashCachePath(dir))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestHashRefresher_LoadsLegacyAndWritesOnlyNew(t *testing.T) {
	t.Parallel()
	legacy, state := t.TempDir(), t.TempDir()
	before := seedCacheDir(t, legacy, "searchDesktop", hx("a"))

	h, log := newTestRefresher(t, state, legacy)
	h.loadCache()

	if got := h.app.hashes.hash("searchDesktop"); got != hx("a") {
		t.Errorf("store hash = %q, want legacy value", got)
	}
	if h.bundle != "web-player.test.js" || h.fetchedAt != 4242 {
		t.Errorf("meta: bundle=%q fetchedAt=%d", h.bundle, h.fetchedAt)
	}
	if _, err := os.Stat(hashCachePath(state)); err != nil {
		t.Errorf("legacy cache not migrated to state dir: %v", err)
	}
	after, err := os.ReadFile(hashCachePath(legacy))
	if err != nil || !bytes.Equal(before, after) {
		t.Errorf("legacy file changed (err=%v)", err)
	}
	if len(log.warns) != 0 {
		t.Errorf("unexpected warnings: %v", log.warns)
	}
}

func TestHashRefresher_PrefersNewOverLegacy(t *testing.T) {
	t.Parallel()
	legacy, state := t.TempDir(), t.TempDir()
	legacyBytes := seedCacheDir(t, legacy, "searchDesktop", hx("a"))
	stateBytes := seedCacheDir(t, state, "searchDesktop", hx("b"))

	h, _ := newTestRefresher(t, state, legacy)
	h.loadCache()

	if got := h.app.hashes.hash("searchDesktop"); got != hx("b") {
		t.Errorf("store hash = %q, want new-location value", got)
	}
	if after, _ := os.ReadFile(hashCachePath(legacy)); !bytes.Equal(legacyBytes, after) {
		t.Error("legacy file changed")
	}
	if after, _ := os.ReadFile(hashCachePath(state)); !bytes.Equal(stateBytes, after) {
		t.Error("state file rewritten although it loaded")
	}
}

func TestHashRefresher_PersistFailureKeepsHashes(t *testing.T) {
	t.Parallel()
	// a regular file as parent makes MkdirAll fail with ENOTDIR even as root
	blocker := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(blocker, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	h, log := newTestRefresher(t, filepath.Join(blocker, "state"), "")
	h.app.hashes.adopt(map[string]string{"searchDesktop": hx("c")})

	h.persist("web-player.test.js", 1)

	if len(log.warns) != 1 || !strings.Contains(log.warns[0], "failed to persist pathfinder hashes") {
		t.Errorf("warns = %v", log.warns)
	}
	if got := h.app.hashes.hash("searchDesktop"); got != hx("c") {
		t.Errorf("hash after failed persist = %q", got)
	}
}

func TestHashRefresher_EmptyStateDirNeverWrites(t *testing.T) {
	t.Parallel()
	h, log := newTestRefresher(t, "", "")
	h.persist("b", 1)
	h.persist("b", 2)
	if len(log.warns) != 0 {
		t.Errorf("warns = %v", log.warns)
	}
}
