package daemon

import (
	"testing"
	"time"
)

func TestMetaAttempt_FailureHoldsOnlyItsTrackAndOnlyForAWhile(t *testing.T) {
	t.Parallel()
	failed := metaAttempt{uri: "spotify:track:a", at: time.Now()}
	if !failed.holds("spotify:track:a", metaRetryAfter) {
		t.Error("a fresh failure should hold off a retry of the same track")
	}
	if failed.holds("spotify:track:b", metaRetryAfter) {
		t.Error("a failure on one track held off another")
	}

	// a network blip must not stick for the rest of the track
	stale := metaAttempt{uri: "spotify:track:a", at: time.Now().Add(-metaRetryAfter - time.Second)}
	if stale.holds("spotify:track:a", metaRetryAfter) {
		t.Error("a failure past the retry window still held")
	}
	if (metaAttempt{}).holds("", metaRetryAfter) {
		t.Error("the zero attempt held an empty uri")
	}
}

func TestMetaAttempt_InFlightFreesAfterTheLookupWouldHaveTimedOut(t *testing.T) {
	t.Parallel()
	if metaInFlightStale <= 15*time.Second {
		t.Fatalf("in-flight window %v must outlast the lookup's 15s timeout", metaInFlightStale)
	}
	dropped := metaAttempt{uri: "spotify:track:a", at: time.Now().Add(-metaInFlightStale - time.Second)}
	if dropped.holds("spotify:track:a", metaInFlightStale) {
		t.Error("a lookup whose result never came back still blocked a new one")
	}
}
