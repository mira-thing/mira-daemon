package main

import "testing"

func TestToDaemonConfig_StateDir(t *testing.T) {
	c := &cliConfig{ConfigDir: "/var/lib/mira"}
	if got := c.toDaemonConfig().StateDir; got != "/var/lib/mira" {
		t.Errorf("StateDir = %q, want ConfigDir", got)
	}
}
