package sock

import (
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/gostdlib/base/context"
)

// exhaustDescriptors lowers the limit of open files and opens files until there are no descriptors left. It returns a
// function that closes them and restores the limit. A test that uses it must not be parallel.
func exhaustDescriptors(t *testing.T) (release func()) {
	t.Helper()

	var orig syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &orig); err != nil {
		t.Fatalf("Getrlimit: %s", err)
	}
	probe, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatalf("open %s: %s", os.DevNull, err)
	}
	low := orig
	low.Cur = uint64(probe.Fd()) + 16
	probe.Close()
	if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &low); err != nil {
		t.Fatalf("Setrlimit: %s", err)
	}
	var files []*os.File
	release = sync.OnceFunc(func() {
		for _, f := range files {
			f.Close()
		}
		syscall.Setrlimit(syscall.RLIMIT_NOFILE, &orig)
	})
	t.Cleanup(release)
	for {
		f, err := os.Open(os.DevNull)
		if err != nil {
			return release
		}
		files = append(files, f)
	}
}

// TestDialRetriesWhenOutOfDescriptors checks that running out of descriptors, which other goroutines release, is
// temporary.
func TestDialRetriesWhenOutOfDescriptors(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s")
	ln, err := Listen(path)
	if err != nil {
		t.Fatalf("Listen(): got err == %s, want err == nil", err)
	}
	defer ln.Close()

	release := exhaustDescriptors(t)
	time.AfterFunc(50*time.Millisecond, release)
	conn, err := Dial(context.Background(), path)
	release()
	if err != nil {
		t.Fatalf("Dial() while out of descriptors for a moment: got err == %s, want err == nil", err)
	}
	conn.Close()
}
