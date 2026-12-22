package target

import (
	"os"
	"testing"
	"time"
)

// TestIdentify tests that on Linux the executable is /proc/self/exe, and that touching the file does not change its ID.
func TestIdentify(t *testing.T) {
	// Not parallel: it changes the time of the test binary, a file outside t.TempDir().

	if exe.Path != procSelf {
		t.Errorf("TestIdentify: got path %s, want %s", exe.Path, procSelf)
	}
	path, err := os.Executable()
	if err != nil {
		t.Fatalf("TestIdentify: got err == %s, want err == nil", err)
	}
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatalf("TestIdentify: got err == %s, want err == nil", err)
	}
	t.Cleanup(
		func() {
			if err := os.Chtimes(path, time.Time{}, fi.ModTime()); err != nil {
				t.Errorf("TestIdentify: restoring the time of %s: got err == %s, want err == nil", path, err)
			}
		},
	)

	later := fi.ModTime().Add(time.Hour)
	if err := os.Chtimes(path, later, later); err != nil {
		t.Fatalf("TestIdentify: got err == %s, want err == nil", err)
	}
	got, err := identify()
	if err != nil {
		t.Fatalf("TestIdentify: got err == %s, want err == nil", err)
	}
	if got != exe {
		t.Errorf("TestIdentify: after touch: got %+v, want %+v", got, exe)
	}
}
