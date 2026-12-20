package daemon

import "testing"

func TestHashRefresher_NilIsANoop(t *testing.T) {
	t.Parallel()
	// voice.hash_rotate off: drift reports and shutdown still run through it
	var h *hashRefresher
	h.trigger()
	h.stop()
}

func TestHashCacheDir_StaysWhereVoiceKeptIt(t *testing.T) {
	t.Parallel()
	if got := hashCacheDir(VoiceConfig{Enabled: true, ModelDir: "/usr/share/mira/voice/models/"}); got != "/usr/share/mira/voice/cache" {
		t.Errorf("default dir = %q", got)
	}
	if got := hashCacheDir(VoiceConfig{ModelDir: "/opt/voice/models"}); got != "/var/local/mira/cache" {
		t.Errorf("voice off dir = %q", got)
	}
	if got := hashCacheDir(VoiceConfig{CacheDir: "/var/local/mira/cache", ModelDir: "/x/models"}); got != "/var/local/mira/cache" {
		t.Errorf("configured dir = %q", got)
	}
}
