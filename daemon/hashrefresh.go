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
	dir    string

	gate      atomic.Bool
	lastRun   atomic.Int64
	mu        sync.Mutex
	bundle    string
	fetchedAt int64
}

// same path voice always used, so an update keeps the table
func hashCacheDir(cfg VoiceConfig) string {
	if cfg.CacheDir != "" {
		return cfg.CacheDir
	}
	if !cfg.Enabled {
		return "/var/local/mira/cache"
	}
	return filepath.Join(filepath.Dir(strings.TrimRight(cfg.ModelDir, "/")), "cache")
}

func newHashRefresher(app *App) *hashRefresher {
	ctx, cancel := context.WithCancel(context.Background())
	return &hashRefresher{app: app, ctx: ctx, cancel: cancel, dir: hashCacheDir(app.cfg.Voice)}
}

func (h *hashRefresher) start() {
	h.bundle, h.fetchedAt = loadHashCacheFile(h.dir, h.app.hashes)
	go h.run()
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
	if countHex(found) == 0 {
		h.app.log.Warnf("hashes: pathfinder hash scrape found no ops, keeping current table")
		return
	}
	complete := haveAllTargets(found)
	if !complete {
		h.app.log.Warnf("hashes: pathfinder hash scrape incomplete (%d/%d ops), keeping the old hashes for the rest",
			countHex(found), len(opHashDefaults))
	}

	changed := h.app.hashes.adopt(found)
	now := time.Now()
	h.mu.Lock()
	if complete {
		h.bundle = bundle
	}
	h.fetchedAt = now.Unix()
	saved := h.bundle
	h.mu.Unlock()
	if err := saveHashCacheFile(h.dir, saved, now.Unix(), h.app.hashes); err != nil {
		h.app.log.Warnf("hashes: failed to persist pathfinder hashes: %v", err)
	}
	if changed > 0 {
		h.app.log.Infof("hashes: pathfinder hashes rotated (%d changed of %d, build %s)",
			changed, len(opHashDefaults), bundle)
	} else {
		h.app.log.Debugf("hashes: pathfinder hashes checked (build %s), none changed", bundle)
	}
}
