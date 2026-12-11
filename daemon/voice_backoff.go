package daemon

import (
	"os"
	"strconv"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const (
	restartBackoffMax    = 5 * time.Minute
	restartBackoffStable = 2 * time.Minute
)

// how a voice helper process ended
type helperExit struct {
	signaled bool
	sig      syscall.Signal
	stopped  bool // exited 0 without the daemon asking
	byDaemon bool // the daemon itself stopped or killed this run
}

// restartBackoff escalates the respawn wait only for signal deaths or stops the daemon didn't cause.
// Not goroutine-safe: each supervisor owns its own.
type restartBackoff struct {
	base, max, stable time.Duration
	now               func() time.Time
	streak            int // consecutive external signal deaths or stops
	startedAt         time.Time
}

func newRestartBackoff(base time.Duration) *restartBackoff {
	return &restartBackoff{
		base:   base,
		max:    restartBackoffMax,
		stable: restartBackoffStable,
		now:    time.Now,
	}
}

// started records a successful spawn; uptime is measured from here
func (b *restartBackoff) started() { b.startedAt = b.now() }

// exited returns the wait before the next spawn, and whether it came from the backoff schedule
func (b *restartBackoff) exited(ex helperExit) (wait time.Duration, backedOff bool) {
	if !b.startedAt.IsZero() && b.now().Sub(b.startedAt) >= b.stable {
		b.streak = 0
	}
	b.startedAt = time.Time{} // an exit with no fresh spawn must not count old uptime
	if !(ex.signaled || ex.stopped) || ex.byDaemon {
		return b.base, false
	}
	b.streak++
	wait = b.base
	for i := 1; i < b.streak && wait < b.max; i++ {
		wait *= 2
	}
	return min(wait, b.max), true
}

// exitFromState reports whether the child died from a signal, and which; nil-safe
func exitFromState(ps *os.ProcessState) (signaled bool, sig syscall.Signal) {
	if ps == nil {
		return false, 0
	}
	ws, ok := ps.Sys().(syscall.WaitStatus)
	if !ok || !ws.Signaled() {
		return false, 0
	}
	return true, ws.Signal()
}

// wakeExit classifies a wake listener exit. oww_wake handles SIGTERM/SIGINT and exits 0, and the
// daemon only ever stops it with SIGKILL, so an exit 0 the daemon didn't ask for is an external stop.
func wakeExit(ps *os.ProcessState, byDaemon bool) helperExit {
	signaled, sig := exitFromState(ps)
	return helperExit{
		signaled: signaled,
		sig:      sig,
		stopped:  !byDaemon && ps != nil && ps.Success(),
		byDaemon: byDaemon,
	}
}

// sigName returns the SIGxxx name, or the number when unknown
func sigName(sig syscall.Signal) string {
	if n := unix.SignalName(sig); n != "" {
		return n
	}
	return strconv.Itoa(int(sig))
}
