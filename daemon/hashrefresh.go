package daemon

import (
	"context"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// hashRefresher keeps the pathfinder hashes current: scrape at startup if stale, weekly after,
// right away on drift. owned by the app so the library works with voice off
type hashRefresher struct {
	app    *App
	ctx    context.Context
	cancel context.CancelFunc
	// dir is the only place the cache is written; empty keeps hashes in memory
	dir string
	// legacyDir is the pre-StateDir voice cache location, read but never written
	legacyDir string
	noDirLog  sync.Once

	gate      atomic.Bool
	lastRun   atomic.Int64
	mu        sync.Mutex
	bundle    string
	fetchedAt int64
}

// hashCacheDirs returns the cache write dir (StateDir) and the old voice-derived dir to read once for migration.
func hashCacheDirs(cfg *Config) (dir, legacy string) {
	dir = cfg.StateDir
	switch {
	case cfg.Voice.CacheDir != "":
		legacy = cfg.Voice.CacheDir
	case cfg.Voice.ModelDir != "":
		legacy = filepath.Join(filepath.Dir(strings.TrimRight(cfg.Voice.ModelDir, "/")), "cache")
	}
	if dir != "" && legacy != "" && filepath.Clean(legacy) == filepath.Clean(dir) {
		legacy = ""
	}
	return dir, legacy
}

func newHashRefresher(app *App) *hashRefresher {
	ctx, cancel := context.WithCancel(context.Background())
	dir, legacy := hashCacheDirs(app.cfg)
	return &hashRefresher{app: app, ctx: ctx, cancel: cancel, dir: dir, legacyDir: legacy}
}

func (h *hashRefresher) start() {
	h.loadCache()
	go h.run()
}

// loadCache seeds the store from dir, falling back to legacyDir and moving it to dir.
func (h *hashRefresher) loadCache() {
	var bundle string
	var fetchedAt int64
	if h.dir != "" {
		bundle, fetchedAt = loadHashCacheFile(h.dir, h.app.hashes)
	}
	if bundle == "" && fetchedAt == 0 && h.legacyDir != "" {
		bundle, fetchedAt = loadHashCacheFile(h.legacyDir, h.app.hashes)
		if bundle != "" || fetchedAt != 0 {
			h.persist(bundle, fetchedAt)
		}
	}
	h.mu.Lock()
	h.bundle, h.fetchedAt = bundle, fetchedAt
	h.mu.Unlock()
}

// persist writes the cache to dir; a failure is logged and the in-memory hashes stay.
func (h *hashRefresher) persist(bundle string, fetchedAt int64) {
	if h.dir == "" {
		h.noDirLog.Do(func() { h.app.log.Debugf("hashes: no state dir, pathfinder hashes stay in memory") })
		return
	}
	if err := saveHashCacheFile(h.dir, bundle, fetchedAt, h.app.hashes); err != nil {
		h.app.log.Warnf("hashes: failed to persist pathfinder hashes: %v", err)
	}
}

func (h *hashRefresher) stop() {
	if h != nil {
		h.cancel()
	}
}

func (h *hashRefresher) run() {
	if err := h.app.waitOnline(h.ctx, 30*time.Minute); err != nil {
		return
	}
	select {
	case <-time.After(15 * time.Second):
	case <-h.ctx.Done():
		return
	}

	h.mu.Lock()
	fetchedAt := h.fetchedAt
	h.mu.Unlock()
	if fetchedAt != 0 && time.Since(time.Unix(fetchedAt, 0)) < 24*time.Hour && h.app.hashes.hasAllTargets() {
		h.app.log.Debugf("hashes: pathfinder hashes fresh (scraped <24h ago), skipping startup scrape")
	} else {
		h.rotateOnce()
	}

	t := time.NewTicker(7 * 24 * time.Hour)
	defer t.Stop()
	for {
		select {
		case <-h.ctx.Done():
			return
		case <-t.C:
			h.rotateOnce()
		}
	}
}

// a query hit a rotated hash. nil-safe
func (h *hashRefresher) trigger() {
	if h == nil {
		return
	}
	if t := h.lastRun.Load(); t != 0 && time.Since(time.Unix(0, t)) < 5*time.Minute {
		return
	}
	go h.rotateOnce()
}

func (h *hashRefresher) rotateOnce() {
	if !h.gate.CompareAndSwap(false, true) {
		return
	}
	defer h.gate.Store(false)
	h.lastRun.Store(time.Now().UnixNano())

	h.mu.Lock()
	cachedBundle := h.bundle
	h.mu.Unlock()

	ctx, cancel := context.WithTimeout(h.ctx, 60*time.Second)
	defer cancel()

	found, bundle, err := newHashScraper(h.app.log).scrape(ctx, cachedBundle)
	if err != nil {
		h.app.log.Warnf("hashes: pathfinder hash scrape failed: %v", err)
		return
	}
	if found == nil {
		return // bundle unchanged since last scrape
	}
	if !haveAllTargets(found) {
		h.app.log.Warnf("hashes: pathfinder hash scrape incomplete (%d/%d ops), keeping current table",
			countHex(found), len(opHashDefaults))
		return
	}

	changed := h.app.hashes.adopt(found)
	now := time.Now()
	h.mu.Lock()
	h.bundle, h.fetchedAt = bundle, now.Unix()
	h.mu.Unlock()
	h.persist(bundle, now.Unix())
	if changed > 0 {
		h.app.log.Infof("hashes: pathfinder hashes rotated (%d changed of %d, build %s)",
			changed, len(opHashDefaults), bundle)
	} else {
		h.app.log.Debugf("hashes: pathfinder hashes checked (build %s), none changed", bundle)
	}
}
