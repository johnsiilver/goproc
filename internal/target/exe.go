package target

import (
	"fmt"
	"io"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"

	"github.com/johnsiilver/goproc/errors"
)

// Exe is the executable of this process.
type Exe struct {
	// Path is what to start another process of this executable with.
	Path string
	// ID identifies the file. It changes when somebody replaces it.
	ID string
}

// ErrReplaced means that the executable file is no longer the one that this process runs. Nothing started from it can
// be trusted to find our functions, so trying again does not help.
var ErrReplaced = errors.New("the executable file was replaced or changed since this process started")

// exe is set during initialization, to make it unlikely that the file was replaced since we were started.
var exe, exeErr = identify()

// Executable returns the executable of this process. Places in a Target are only valid in processes that have the same
// Exe.ID.
func Executable() (Exe, error) {
	if exeErr != nil {
		return Exe{}, fmt.Errorf("could not identify the executable: %w", exeErr)
	}
	return exe, nil
}

// Launcher returns what to start other processes of this executable from, for as long as dir exists. self is what
// Executable() returned. A process started from the result reports the ID of the result, and runs the same file as
// this one even if the file at self.Path is replaced later. dir must be private to this user, and is where a copy of
// the executable is kept on systems that need one. An error that wraps ErrReplaced means self.Path no longer has
// self.ID.
func Launcher(dir string, self Exe) (Exe, error) {
	return launcher(dir, self)
}

// identify returns what changes when somebody replaces the executable. Reading all of it would take longer than
// starting a process does.
func identify() (Exe, error) {
	path, err := exePath()
	if err != nil {
		return Exe{}, err
	}
	id, err := statID(path)
	if err != nil {
		return Exe{}, err
	}
	return Exe{Path: path, ID: id}, nil
}

// statID returns the ID of the file at path.
func statID(path string) (string, error) {
	var s unix.Stat_t
	if err := unix.Stat(path, &s); err != nil {
		return "", fmt.Errorf("%s: %w", path, err)
	}
	return idOf(path, &s), nil
}

// fullID identifies a file by what changes when it is replaced, renamed over or written to.
func fullID(s *unix.Stat_t) string {
	return fmt.Sprintf("%d %d %d %d", s.Dev, s.Ino, s.Size, s.Mtim.Nano())
}

// inodeID identifies a file by where it is stored. That is enough for a file that cannot be replaced, such as the one
// that a running process was started from, which the kernel keeps until the process exits.
func inodeID(s *unix.Stat_t) string {
	return fmt.Sprintf("%d %d", s.Dev, s.Ino)
}

// copier makes dst a file with the contents of the executable, which must still have self.ID, and returns it as what to
// start other processes from.
type copier func(self Exe, dst string) (Exe, error)

// copiers are tried in order. A clone shares the blocks of the file, so it costs nothing, and as a file of its own it
// keeps the contents even if the original is overwritten in place. A hard link costs nothing either, but is the same
// file, so it is only safe from the original being replaced, not from it being overwritten. A copy works everywhere.
var copiers = []copier{cloneExe, linkExe, copyExe}

// privateCopy puts a copy of the executable self in dir, and returns it as what to start other processes from.
//
// What must hold is that a child is accepted only if it runs the same bytes as this process. The spawner accepts a
// child that reports the ID it expects, and a child reports the ID of the file its os.Executable() names, which is the
// copy. So the expected ID is the copy's own, and what makes that safe is how the copy is made:
//   - A clone or a copy is made from the open original, after checking that it still has self.ID, the identity
//     recorded at package initialization. The check is repeated after, so the copy has the bytes the original had while
//     it was the file this process was started from. The copy is a new file, with its own inode, size and time, and
//     it is its ID that is expected. Changing the copy later changes that ID, so its children are refused.
//   - A hard link is the original itself, so its ID must be self.ID, which is checked after the link exists. That
//     rules out linking a file that replaced the original. Overwriting the original in place also changes the link's
//     ID, so its children are refused. That is safe, but stops new processes, which a clone does not.
//
// Either way a file that changed between the start of this process and now is an error that wraps ErrReplaced.
func privateCopy(dir string, self Exe) (Exe, error) {
	sub := filepath.Join(dir, "exe")
	if err := os.Mkdir(sub, 0700); err != nil {
		return Exe{}, err
	}
	dst := filepath.Join(sub, filepath.Base(self.Path))

	var errs []error
	for _, c := range copiers {
		got, err := c(self, dst)
		if err == nil {
			return got, nil
		}
		os.Remove(dst) // A copier that failed can leave a partial file behind.
		if errors.Is(err, ErrReplaced) {
			return Exe{}, err
		}
		errs = append(errs, err)
	}
	return Exe{}, fmt.Errorf("could not copy the executable to %s: %w", sub, errors.Join(errs...))
}

// cloneExe makes dst a clone of the executable.
func cloneExe(self Exe, dst string) (Exe, error) {
	return fromOpen(self, dst, clone)
}

// copyExe makes dst a copy of the executable.
func copyExe(self Exe, dst string) (Exe, error) {
	return fromOpen(self, dst, copyFile)
}

// linkExe makes dst a hard link to the executable.
func linkExe(self Exe, dst string) (Exe, error) {
	if err := os.Link(self.Path, dst); err != nil {
		return Exe{}, err
	}
	var s unix.Stat_t
	if err := unix.Stat(dst, &s); err != nil {
		return Exe{}, fmt.Errorf("%s: %w", dst, err)
	}
	if idOf(self.Path, &s) != self.ID {
		return Exe{}, fmt.Errorf("%s: %w", self.Path, ErrReplaced)
	}
	return Exe{Path: dst, ID: self.ID}, nil
}

// fromOpen makes dst from the open executable with mk, checking before and after that it is the file this process was
// started from.
func fromOpen(self Exe, dst string, mk func(src *os.File, dst string) error) (Exe, error) {
	src, err := os.Open(self.Path)
	if err != nil {
		return Exe{}, err
	}
	defer src.Close()

	if err := unchanged(src, self); err != nil {
		return Exe{}, err
	}
	if err := mk(src, dst); err != nil {
		return Exe{}, err
	}
	if err := unchanged(src, self); err != nil {
		return Exe{}, err
	}
	id, err := statID(dst)
	if err != nil {
		return Exe{}, err
	}
	return Exe{Path: dst, ID: id}, nil
}

// unchanged returns an error that wraps ErrReplaced if f does not have self.ID.
func unchanged(f *os.File, self Exe) error {
	var s unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &s); err != nil {
		return fmt.Errorf("%s: %w", self.Path, err)
	}
	if idOf(self.Path, &s) != self.ID {
		return fmt.Errorf("%s: %w", self.Path, ErrReplaced)
	}
	return nil
}

// copyFile makes dst a copy of src, which must be at its start.
func copyFile(src *os.File, dst string) error {
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0700)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, src); err != nil {
		out.Close()
		return err
	}
	return out.Close()
}
