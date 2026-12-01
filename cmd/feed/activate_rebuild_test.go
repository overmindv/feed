package main

import (
	"io"
	"testing"
)

func TestActivateRebuildRequiresExactConfirmation(t *testing.T) {
	t.Parallel()
	for _, args := range [][]string{nil, {"-run", "fixture"}, {"-run", "../bad", "-confirm-run", "../bad"},
		{"-run", "fixture", "-confirm-run", "another"}, {"-run", "fixture", "-confirm-run", "fixture", "extra"}} {
		if err := runActivateRebuild(args, io.Discard); err == nil || err.Error() != "usage: feed activate-feed-rebuild -run ID -confirm-run ID" {
			t.Error("invalid confirmation reached runtime configuration", args, err)
		}
	}
}
