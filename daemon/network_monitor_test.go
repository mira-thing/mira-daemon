package daemon

import (
	"testing"
	"time"
)

func TestNetProbeState_FastPathOffline(t *testing.T) {
	var s netProbeState
	probes := 0
	now := time.Unix(1000, 0)

	ok := s.check(now, true, true, func() bool { return false }, func() bool {
		probes++
		return true
	})
	if ok {
		t.Fatal("expected false when link/route is down")
	}
	if probes != 0 {
		t.Fatalf("expected 0 probes when link/route is down, got %d", probes)
	}
}

func TestNetProbeState_OnlineCachesSuccessAndReprobesOnFailure(t *testing.T) {
	var s netProbeState
	probes := 0
	probeResult := true
	now := time.Unix(1000, 0)
	linkUp := func() bool { return true }
	probe := func() bool {
		probes++
		return probeResult
	}

	// Initial probe succeeds.
	if !s.check(now, false, false, linkUp, probe) {
		t.Fatal("expected initial check to succeed")
	}
	if probes != 1 {
		t.Fatalf("expected 1 probe, got %d", probes)
	}

	// Subsequent ticks within onlineProbeInterval reuse cached success.
	for i := 1; i < int(onlineProbeInterval/time.Second); i++ {
		if !s.check(now.Add(time.Duration(i)*time.Second), true, true, linkUp, probe) {
			t.Fatalf("expected cached success at +%ds", i)
		}
	}
	if probes != 1 {
		t.Fatalf("expected 1 probe during online interval, got %d", probes)
	}

	// At onlineProbeInterval, probe runs again; simulate upstream drop.
	probeResult = false
	t20 := now.Add(onlineProbeInterval)
	if s.check(t20, true, true, linkUp, probe) {
		t.Fatal("expected false when upstream probe fails")
	}
	if probes != 2 {
		t.Fatalf("expected 2 probes at interval boundary, got %d", probes)
	}

	// Failure while still online must not be cached: next 1s tick re-probes immediately.
	if s.check(t20.Add(time.Second), true, true, linkUp, probe) {
		t.Fatal("expected false on immediate retry")
	}
	if probes != 3 {
		t.Fatalf("expected 3 probes (no failure caching while online), got %d", probes)
	}
}

func TestNetProbeState_OfflineThrottlesAndFastProbesOnLinkUp(t *testing.T) {
	var s netProbeState
	probes := 0
	probeResult := false
	linkOK := true
	now := time.Unix(1000, 0)
	linkUp := func() bool { return linkOK }
	probe := func() bool {
		probes++
		return probeResult
	}

	// Initial failed probe while offline & emitted.
	if s.check(now, false, true, linkUp, probe) {
		t.Fatal("expected false")
	}
	if probes != 1 {
		t.Fatalf("expected 1 probe, got %d", probes)
	}

	// Throttled for offlineProbeInterval while link remains up.
	for i := 1; i < int(offlineProbeInterval/time.Second); i++ {
		if s.check(now.Add(time.Duration(i)*time.Second), false, true, linkUp, probe) {
			t.Fatal("expected false during offline throttle")
		}
	}
	if probes != 1 {
		t.Fatalf("expected 1 probe during offline throttle, got %d", probes)
	}

	// At offlineProbeInterval, probes again and detects recovery.
	probeResult = true
	t5 := now.Add(offlineProbeInterval)
	if !s.check(t5, false, true, linkUp, probe) {
		t.Fatal("expected true on recovery probe")
	}
	if probes != 2 {
		t.Fatalf("expected 2 probes at offline interval, got %d", probes)
	}

	// Link drops then comes back up while offline: should probe immediately on link-up.
	linkOK = false
	s.check(t5.Add(time.Second), false, true, linkUp, probe)
	linkOK = true
	probeResult = false
	if s.check(t5.Add(2*time.Second), false, true, linkUp, probe) {
		t.Fatal("expected false when probe fails on link-up")
	}
	if probes != 3 {
		t.Fatalf("expected immediate probe on link-up, got %d", probes)
	}
}
