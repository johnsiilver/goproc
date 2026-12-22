package target

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"

	"github.com/johnsiilver/goproc/errors"
)

// procSelf always refers to the file that this process runs, even after it was replaced or removed.
const procSelf = "/proc/self/exe"

// exePath returns the path to start another process of this executable with. A process started from procSelf runs the
// same file as this one, and finds the same file at procSelf when it identifies itself.
//
// Without /proc, os.Executable() fails as well, as it reads procSelf. That error is what New() reports. A private copy
// would not help: making one needs the path of the executable, and a child started from it could not find itself.
func exePath() (string, error) {
	if _, err := os.Stat(procSelf); err == nil {
		return procSelf, nil
	}
	return os.Executable()
}

// idOf returns the ID of the file at path, which has s. The file behind procSelf is the one this process was started
// from, which the kernel keeps for as long as the process runs, even after the path it had was replaced. So where it
// is stored identifies it. Its time is left out because touch changes it without changing the code, which would refuse
// every child for good. Its size is left out with it: writing to a file that a process runs is normally refused
// (ETXTBSY), and a write that got through would already break the processes that run it.
func idOf(path string, s *unix.Stat_t) string {
	if path == procSelf {
		return inodeID(s)
	}
	return fullID(s)
}

// launcher returns self, as starting from procSelf always runs the same file as this process.
func launcher(_ string, self Exe) (Exe, error) {
	return self, nil
}

// clone is not used on Linux, where procSelf makes a copy unnecessary.
func clone(_ *os.File, _ string) error {
	return fmt.Errorf("cloning a file: %w", errors.ErrUnsupported)
}
