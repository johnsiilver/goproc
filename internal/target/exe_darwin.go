package target

import (
	"os"

	"golang.org/x/sys/unix"
)

// exePath returns the path of the file that this process was started from. macOS has nothing like /proc/self/exe.
// A child that was started from a private copy finds the copy here, as the kernel tells a process the path it was
// started from, not its os.Args[0].
func exePath() (string, error) {
	return os.Executable()
}

// idOf returns the ID of the file at path, which has s. Anything at a path can be replaced, so it includes what changes
// when that happens.
func idOf(_ string, s *unix.Stat_t) string {
	return fullID(s)
}

// launcher returns a private copy of the executable. Without one, every process would be started from whatever is at
// self.Path now, and once that file is replaced or rebuilt no new process could be started.
func launcher(dir string, self Exe) (Exe, error) {
	return privateCopy(dir, self)
}

// clone makes dst an APFS clone of src. It fails on a file system that does not support clones, or if dst is on
// another volume.
func clone(src *os.File, dst string) error {
	return unix.Fclonefileat(int(src.Fd()), unix.AT_FDCWD, dst, 0)
}
