package daemon

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"sync"
	"testing"
	"time"

	librespot "github.com/devgianlu/go-librespot"
)

const (
	scriptExit0 = "sleep 0.05; exit 0"
	scriptTerm  = "kill -TERM $$"
	scriptExit3 = "exit 3"
	// exec so SIGKILL hits the process holding stdout, not a shell with a sleep child
	scriptHang = "exec sleep 30"
)

type wakeLoopRun struct {
	v      *voiceService
	mu     sync.Mutex
	waits  []time.Duration
	spawns int
}

// runWakeLoopScripts runs the wake loop over one fake helper per script. Each restart wait is
// recorded and passed to hook (may be nil) with its 0-based index. onSpawn (may be nil) runs in its
// own goroutine as each helper is built. The loop ends once every script has run and been waited on.
func runWakeLoopScripts(t *testing.T, scripts []string, hook func(r *wakeLoopRun, i int), onSpawn func(r *wakeLoopRun, i int)) *wakeLoopRun {
	t.Helper()
	if runtime.GOOS != "linux" {
		t.Skip("needs /bin/sh and Linux wait status semantics")
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	r := &wakeLoopRun{}
	v := &voiceService{
		app:        &App{log: &librespot.NullLogger{}},
		ctx:        ctx,
		cancel:     cancel,
		wakeSignal: make(chan struct{}, 1),
	}
	v.wakeEnabled.Store(true)
	r.v = v
	v.wakeCmd = func(ctx context.Context, _ float64) *exec.Cmd {
		r.mu.Lock()
		defer r.mu.Unlock()
		i := r.spawns
		r.spawns++
		if onSpawn != nil {
			go onSpawn(r, i)
		}
		return exec.CommandContext(ctx, "sh", "-c", scripts[i])
	}
	v.wakeWait = func(d time.Duration) bool {
		r.mu.Lock()
		i := len(r.waits)
		r.waits = append(r.waits, d)
		spawned := r.spawns
		r.mu.Unlock()
		if hook != nil {
			hook(r, i)
		}
		if spawned >= len(scripts) {
			cancel()
			return false
		}
		return true
	}

	done := make(chan struct{})
	go func() { v.runWakeLoop(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		cancel()
		t.Fatal("wake loop did not return")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r
}

func (r *wakeLoopRun) wantWaits(t *testing.T, want ...time.Duration) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if !reflect.DeepEqual(r.waits, want) {
		t.Fatalf("waits = %v, want %v", r.waits, want)
	}
}

// stops the helper once its script has touched ready, the way the daemon does for a mic toggle or retune
func cancelWhenReady(t *testing.T, ready string, before func()) func(r *wakeLoopRun, i int) {
	return func(r *wakeLoopRun, _ int) {
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if _, err := os.Stat(ready); err == nil {
				if before != nil {
					before()
				}
				if c := r.v.wakeCancel.Load(); c != nil {
					(*c)()
				}
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Error("helper never signalled ready")
	}
}

func TestWakeLoopExitZeroBacksOff(t *testing.T) {
	r := runWakeLoopScripts(t, []string{scriptExit0, scriptExit0, scriptExit0, scriptExit0}, nil, nil)
	r.wantWaits(t, 1*time.Second, 2*time.Second, 4*time.Second, 8*time.Second)
}

func TestWakeLoopSIGTERMBacksOff(t *testing.T) {
	r := runWakeLoopScripts(t, []string{scriptTerm, scriptTerm, scriptTerm, scriptTerm}, nil, nil)
	r.wantWaits(t, 1*time.Second, 2*time.Second, 4*time.Second, 8*time.Second)
}

func TestWakeLoopMixedSharesStreak(t *testing.T) {
	r := runWakeLoopScripts(t, []string{scriptExit0, scriptTerm, scriptExit0}, nil, nil)
	r.wantWaits(t, 1*time.Second, 2*time.Second, 4*time.Second)
}

func TestWakeLoopStaleThrRestartDoesNotSkipWait(t *testing.T) {
	r := runWakeLoopScripts(t, []string{scriptTerm, scriptTerm, scriptTerm}, func(r *wakeLoopRun, i int) {
		if i == 0 {
			r.v.thrRestart.Store(true)
		}
	}, nil)
	r.wantWaits(t, 1*time.Second, 2*time.Second, 4*time.Second)
	if r.v.thrRestart.Load() {
		t.Fatal("thrRestart still set after the loop consumed it")
	}
}

// the pre-fix condition (&& !backedOff) skipped the wait here, since a plain exit isn't backed off
func TestWakeLoopStaleThrRestartAfterPlainExitDoesNotSkipWait(t *testing.T) {
	r := runWakeLoopScripts(t, []string{scriptExit3, scriptExit3, scriptExit3}, func(r *wakeLoopRun, i int) {
		if i == 0 {
			r.v.thrRestart.Store(true)
		}
	}, nil)
	r.wantWaits(t, 1*time.Second, 1*time.Second, 1*time.Second)
	if r.v.thrRestart.Load() {
		t.Fatal("thrRestart still set after the loop consumed it")
	}
}

func TestWakeLoopDaemonCancelKeepsFixedWait(t *testing.T) {
	ready := filepath.Join(t.TempDir(), "ready")
	hang := "touch " + ready + "; " + scriptHang
	r := runWakeLoopScripts(t, []string{scriptTerm, scriptTerm, hang}, nil,
		func(r *wakeLoopRun, i int) {
			if i == 2 {
				cancelWhenReady(t, ready, nil)(r, i)
			}
		})
	r.wantWaits(t, 1*time.Second, 2*time.Second, 1*time.Second)
}

func TestWakeLoopDaemonCancelWithThrRestartSkipsWait(t *testing.T) {
	ready := filepath.Join(t.TempDir(), "ready")
	hang := "touch " + ready + "; " + scriptHang
	r := runWakeLoopScripts(t, []string{hang, scriptTerm}, nil,
		func(r *wakeLoopRun, i int) {
			if i == 0 {
				cancelWhenReady(t, ready, func() { r.v.thrRestart.Store(true) })(r, i)
			}
		})
	r.wantWaits(t, 1*time.Second)
	if r.spawns != 2 {
		t.Fatalf("spawns = %d, want 2", r.spawns)
	}
}

func TestWakeLoopNonZeroExitKeepsFixedWait(t *testing.T) {
	r := runWakeLoopScripts(t, []string{scriptExit3, scriptExit3, scriptExit3}, nil, nil)
	r.wantWaits(t, 1*time.Second, 1*time.Second, 1*time.Second)
}
