package daemon

import (
	"os"
	"os/exec"
	"runtime"
	"syscall"
	"testing"
	"time"
)

type fakeClock struct{ t time.Time }

func (c *fakeClock) now() time.Time          { return c.t }
func (c *fakeClock) advance(d time.Duration) { c.t = c.t.Add(d) }

func newTestBackoff(base time.Duration) (*restartBackoff, *fakeClock) {
	clk := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	b := newRestartBackoff(base)
	b.now = clk.now
	return b, clk
}

var (
	extKill = helperExit{signaled: true, sig: syscall.SIGKILL}
	extTerm = helperExit{signaled: true, sig: syscall.SIGTERM}
)

// one spawn that dies after up
func cycle(b *restartBackoff, clk *fakeClock, up time.Duration, ex helperExit) (time.Duration, bool) {
	b.started()
	clk.advance(up)
	return b.exited(ex)
}

func TestRestartBackoffSchedule(t *testing.T) {
	cases := []struct {
		base time.Duration
		want []int
	}{
		{2 * time.Second, []int{2, 4, 8, 16, 32, 64, 128, 256, 300, 300}},
		{time.Second, []int{1, 2, 4, 8, 16, 32, 64, 128, 256, 300, 300}},
	}
	for _, c := range cases {
		b, clk := newTestBackoff(c.base)
		for i, w := range c.want {
			got, backed := cycle(b, clk, time.Second, extKill)
			if !backed || got != time.Duration(w)*time.Second {
				t.Fatalf("base %s kill %d: got (%s, %v), want %ds", c.base, i+1, got, backed, w)
			}
		}
		for i := 0; i < 100; i++ {
			got, _ := cycle(b, clk, time.Second, extKill)
			if got != restartBackoffMax {
				t.Fatalf("base %s iteration %d: got %s, want cap %s", c.base, i, got, restartBackoffMax)
			}
		}
	}
}

func TestRestartBackoffResetAfterStableUptime(t *testing.T) {
	b, clk := newTestBackoff(2 * time.Second)
	for _, want := range []time.Duration{2 * time.Second, 4 * time.Second} {
		if got, _ := cycle(b, clk, time.Second, extKill); got != want {
			t.Fatalf("got %s, want %s", got, want)
		}
	}
	if got, _ := cycle(b, clk, restartBackoffStable, extKill); got != 2*time.Second {
		t.Fatalf("after stable uptime: got %s, want 2s", got)
	}

	b, clk = newTestBackoff(2 * time.Second)
	cycle(b, clk, time.Second, extKill)
	cycle(b, clk, time.Second, extKill)
	if got, _ := cycle(b, clk, restartBackoffStable-time.Nanosecond, extKill); got != 8*time.Second {
		t.Fatalf("just under stable uptime: got %s, want 8s", got)
	}
}

func TestRestartBackoffStableUptimeResetsOnNormalExit(t *testing.T) {
	b, clk := newTestBackoff(2 * time.Second)
	cycle(b, clk, time.Second, extKill)
	cycle(b, clk, time.Second, extKill)
	if got, backed := cycle(b, clk, restartBackoffStable, helperExit{}); got != 2*time.Second || backed {
		t.Fatalf("normal exit: got (%s, %v), want (2s, false)", got, backed)
	}
	if got, _ := cycle(b, clk, time.Second, extKill); got != 2*time.Second {
		t.Fatalf("kill after stable normal exit: got %s, want 2s", got)
	}
}

func TestRestartBackoffNoFreshSpawnKeepsStreak(t *testing.T) {
	b, clk := newTestBackoff(2 * time.Second)
	cycle(b, clk, time.Second, extKill)
	clk.advance(10 * time.Minute)
	if got, backed := b.exited(helperExit{}); got != 2*time.Second || backed {
		t.Fatalf("pre-start failure: got (%s, %v), want (2s, false)", got, backed)
	}
	if got, _ := cycle(b, clk, time.Second, extKill); got != 4*time.Second {
		t.Fatalf("got %s, want 4s", got)
	}
}

func TestRestartBackoffNonSignalKeepsFixedWait(t *testing.T) {
	b, clk := newTestBackoff(2 * time.Second)
	cycle(b, clk, time.Second, extKill)
	if got, backed := cycle(b, clk, time.Second, helperExit{}); got != 2*time.Second || backed {
		t.Fatalf("got (%s, %v), want (2s, false)", got, backed)
	}
	if b.streak != 1 {
		t.Fatalf("streak = %d, want 1", b.streak)
	}
	if got, _ := cycle(b, clk, time.Second, extKill); got != 4*time.Second {
		t.Fatalf("got %s, want 4s", got)
	}
}

func TestRestartBackoffDaemonInitiated(t *testing.T) {
	b, clk := newTestBackoff(2 * time.Second)
	ex := helperExit{signaled: true, sig: syscall.SIGKILL, byDaemon: true}
	for i := 0; i < 3; i++ {
		if got, backed := cycle(b, clk, time.Second, ex); got != 2*time.Second || backed {
			t.Fatalf("got (%s, %v), want (2s, false)", got, backed)
		}
	}
	if b.streak != 0 {
		t.Fatalf("streak = %d, want 0", b.streak)
	}
}

func TestRestartBackoffSIGTERM(t *testing.T) {
	b, clk := newTestBackoff(2 * time.Second)
	for _, want := range []time.Duration{2 * time.Second, 4 * time.Second, 8 * time.Second} {
		if got, backed := cycle(b, clk, time.Second, extTerm); got != want || !backed {
			t.Fatalf("got (%s, %v), want (%s, true)", got, backed, want)
		}
	}
}

func TestExitFromState(t *testing.T) {
	if signaled, _ := exitFromState(nil); signaled {
		t.Fatal("nil state reported as signaled")
	}
	if runtime.GOOS != "linux" {
		t.Skip("needs /bin/sh and Linux wait status semantics")
	}

	cmd := exec.Command("sh", "-c", "kill -TERM $$")
	_ = cmd.Run()
	if signaled, sig := exitFromState(cmd.ProcessState); !signaled || sig != syscall.SIGTERM {
		t.Fatalf("killed child: got (%v, %v), want (true, SIGTERM)", signaled, sig)
	}

	cmd = exec.Command("sh", "-c", "exit 3")
	_ = cmd.Run()
	if signaled, _ := exitFromState(cmd.ProcessState); signaled {
		t.Fatal("normal exit reported as signaled")
	}
}

func TestWakeExit(t *testing.T) {
	if ex := wakeExit(nil, false); ex != (helperExit{}) {
		t.Fatalf("nil state: got %+v, want zero value", ex)
	}
	if runtime.GOOS != "linux" {
		t.Skip("needs /bin/sh and Linux wait status semantics")
	}
	run := func(script string) *os.ProcessState {
		cmd := exec.Command("sh", "-c", script)
		_ = cmd.Run()
		return cmd.ProcessState
	}

	if ex := wakeExit(run("exit 0"), false); !ex.stopped || ex.signaled || ex.byDaemon {
		t.Fatalf("exit 0: got %+v, want stopped only", ex)
	}
	if ex := wakeExit(run("exit 0"), true); ex.stopped || !ex.byDaemon {
		t.Fatalf("exit 0 by daemon: got %+v, want not stopped", ex)
	}
	if ex := wakeExit(run("exit 3"), false); ex.stopped || ex.signaled {
		t.Fatalf("exit 3: got %+v, want neither", ex)
	}
	if ex := wakeExit(run("kill -TERM $$"), false); !ex.signaled || ex.sig != syscall.SIGTERM || ex.stopped {
		t.Fatalf("SIGTERM: got %+v, want signaled SIGTERM only", ex)
	}
}

func TestRestartBackoffStopped(t *testing.T) {
	b, clk := newTestBackoff(time.Second)
	stop := helperExit{stopped: true}
	for _, want := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second} {
		if got, backed := cycle(b, clk, time.Second, stop); got != want || !backed {
			t.Fatalf("got (%s, %v), want (%s, true)", got, backed, want)
		}
	}
	if got, _ := cycle(b, clk, time.Second, extTerm); got != 8*time.Second {
		t.Fatalf("signal after stops: got %s, want 8s (shared streak)", got)
	}

	b, clk = newTestBackoff(time.Second)
	if got, backed := cycle(b, clk, time.Second, helperExit{stopped: true, byDaemon: true}); got != time.Second || backed {
		t.Fatalf("stopped by daemon: got (%s, %v), want (1s, false)", got, backed)
	}
	if b.streak != 0 {
		t.Fatalf("streak = %d, want 0", b.streak)
	}
}

func TestSigName(t *testing.T) {
	for sig, want := range map[syscall.Signal]string{
		syscall.SIGTERM:     "SIGTERM",
		syscall.SIGKILL:     "SIGKILL",
		syscall.Signal(200): "200",
	} {
		if got := sigName(sig); got != want {
			t.Fatalf("sigName(%d) = %q, want %q", int(sig), got, want)
		}
	}
}
