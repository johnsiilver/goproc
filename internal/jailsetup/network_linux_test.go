package jailsetup

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestTail checks that only the end of what slirp4netns said is kept for an error.
func TestTail(t *testing.T) {
	var empty tail
	if got := empty.String(); got != "" {
		t.Errorf("tail.String() with nothing written: got %q, want \"\"", got)
	}
	var out tail
	out.Write([]byte(strings.Repeat("x", tailSize)))
	out.Write([]byte("\nlast words\n"))
	got := out.String()
	if !strings.HasSuffix(got, "\nlast words") || len(got) > tailSize+2 || !strings.HasPrefix(got, ":\n") {
		t.Errorf("tail.String(): got %d bytes ending in %q, want at most %d ending in \"last words\"", len(got), got[max(0, len(got)-20):], tailSize+2)
	}
}

// TestProbeEgress checks that the probe of egress rules sets up a network as for a worker where that works, and reports
// what slirp4netns said where it does not, as one too old for an option it is given would. It needs root and the
// helpers of egress rules.
func TestProbeEgress(t *testing.T) {
	if os.Geteuid() != 0 || os.Getenv("WORKER_JAIL_TEST_PRIVILEGED") == "" {
		t.Skip("needs root and WORKER_JAIL_TEST_PRIVILEGED")
	}
	for _, tool := range egressTools {
		if Detected(0).Tools[tool] == "" {
			t.Skipf("needs %s", tool)
		}
	}
	for _, ipv6 := range []bool{false, true} {
		if err := probeEgress(ipv6); err != nil {
			t.Errorf("probeEgress(%t): got err == %v, want nil", ipv6, err)
		}
	}

	old := filepath.Join(t.TempDir(), "slirp4netns")
	if err := os.WriteFile(old, []byte("#!/bin/sh\necho 'unrecognized option --disable-dns' >&2\nexit 1\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	tools := Host.Tools
	Host.Tools = maps.Clone(tools)
	Host.Tools["slirp4netns"] = old
	defer func() { Host.Tools = tools }()
	if err := probeEgress(false); err == nil || !strings.Contains(err.Error(), "unrecognized option --disable-dns") {
		t.Errorf("probeEgress() with a slirp4netns that rejects an option: got err == %v, want what it said", err)
	}

	// One that never reports that it is ready, nor exits.
	if err := os.WriteFile(old, []byte("#!/bin/sh\nexec sleep 300\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	timeout := probeTimeout
	probeTimeout = 200 * time.Millisecond
	defer func() { probeTimeout = timeout }()
	done := make(chan error, 1)
	go func() { done <- probeEgress(false) }()
	select {
	case err := <-done:
		if !errors.Is(err, errProbeTimeout) {
			t.Errorf("probeEgress() with a slirp4netns that hangs: got err == %v, want a timeout", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("probeEgress() with a slirp4netns that hangs did not return")
	}
}

// TestEgressProbeErrorTimeout checks that the egress probe reports a timeout where reading slirp4netns's readiness
// reached its deadline before the context of the probe, which has the same one, was ended, as its timer had not fired.
func TestEgressProbeErrorTimeout(t *testing.T) {
	err := fmt.Errorf("wait for slirp4netns readiness: %w", os.ErrDeadlineExceeded)
	if got := egressProbeError(context.Background(), err); !errors.Is(got, errProbeTimeout) {
		t.Errorf("egressProbeError(%v): got %v, want a timeout", err, got)
	}
	err = errors.New("unrecognized option")
	if got := egressProbeError(context.Background(), err); errors.Is(got, errProbeTimeout) {
		t.Errorf("egressProbeError(%v): got %v, want no timeout", err, got)
	}
}
