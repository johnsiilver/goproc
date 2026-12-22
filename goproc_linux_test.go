package goproc

import (
	"os"
	"testing"
	"time"
)

// TestGoTouched tests that on Linux, where children are started from /proc/self/exe, changing the time of the
// executable while the program runs does not stop children from being accepted.
func TestGoTouched(t *testing.T) {
	// Not parallel: it changes the time of the test binary, a file outside t.TempDir().

	path, err := os.Executable()
	if err != nil {
		t.Fatalf("TestGoTouched: got err == %s, want err == nil", err)
	}
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatalf("TestGoTouched: got err == %s, want err == nil", err)
	}
	t.Cleanup(
		func() {
			if err := os.Chtimes(path, time.Time{}, fi.ModTime()); err != nil {
				t.Errorf("TestGoTouched: restoring the time of %s: got err == %s, want err == nil", path, err)
			}
		},
	)

	ctx, _ := newRuntime(t)
	later := fi.ModTime().Add(time.Hour)
	if err := os.Chtimes(path, later, later); err != nil {
		t.Fatalf("TestGoTouched: got err == %s, want err == nil", err)
	}
	if r := <-Go(ctx, doubleFn, 21); r.Err != nil || r.V != 42 {
		t.Errorf("TestGoTouched: got (%d, %v), want (42, nil)", r.V, r.Err)
	}
}
