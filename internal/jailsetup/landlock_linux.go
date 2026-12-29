package jailsetup

import (
	"fmt"
	"os"
	"syscall"
	"unsafe"

	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/jail"
	"golang.org/x/sys/unix"
)

const (
	readAccess  = unix.LANDLOCK_ACCESS_FS_READ_FILE | unix.LANDLOCK_ACCESS_FS_READ_DIR
	writeAccess = unix.LANDLOCK_ACCESS_FS_WRITE_FILE | unix.LANDLOCK_ACCESS_FS_TRUNCATE |
		unix.LANDLOCK_ACCESS_FS_REMOVE_DIR | unix.LANDLOCK_ACCESS_FS_REMOVE_FILE | unix.LANDLOCK_ACCESS_FS_MAKE_DIR |
		unix.LANDLOCK_ACCESS_FS_MAKE_REG | unix.LANDLOCK_ACCESS_FS_MAKE_SOCK | unix.LANDLOCK_ACCESS_FS_MAKE_FIFO |
		unix.LANDLOCK_ACCESS_FS_MAKE_SYM | unix.LANDLOCK_ACCESS_FS_REFER

	// tsyncABI is the first Landlock ABI with LANDLOCK_RESTRICT_SELF_TSYNC, which restricts all threads in the kernel.
	tsyncABI = 8
)

// landlockABI returns the Landlock ABI of the kernel, if it is enough for a filesystem policy.
func landlockABI(restrictUnix bool) (uintptr, error) {
	abi, _, errno := unix.Syscall(unix.SYS_LANDLOCK_CREATE_RULESET, 0, 0, unix.LANDLOCK_CREATE_RULESET_VERSION)
	if errno != 0 {
		err := fmt.Errorf("query Landlock ABI: %w", errno)
		if errno == unix.ENOSYS || errno == unix.EOPNOTSUPP {
			err = errors.Permanent(fmt.Errorf("filesystem policy requires Landlock, which the kernel does not provide or "+
				"has disabled (see the lsm= boot parameter): %w", errno))
		}
		return 0, err
	}
	minABI := uintptr(6)
	if restrictUnix {
		minABI = 9
	}
	if abi < minABI {
		return 0, errors.Permanent(fmt.Errorf("filesystem policy requires Landlock ABI %d, kernel provides %d", minABI, abi))
	}
	return abi, nil
}

// checkLandlock checks that a worker of this executable can apply a filesystem policy.
func checkLandlock(restrictUnix bool) error {
	abi, err := landlockABI(restrictUnix)
	if err != nil {
		return err
	}
	if abi < tsyncABI {
		// Without TSYNC every thread is restricted with AllThreadsSyscall, which a cgo build does not support.
		if _, _, errno := syscall.AllThreadsSyscall(unix.SYS_GETPID, 0, 0, 0); errno == unix.ENOTSUP {
			return errors.Permanent(fmt.Errorf("filesystem policy in a cgo build requires Landlock ABI %d or later, "+
				"kernel provides %d; build with CGO_ENABLED=0 or use a newer kernel", tsyncABI, abi))
		}
	}
	return nil
}

// pinHow is how Pin opens paths.
var pinHow = unix.OpenHow{Flags: unix.O_PATH | unix.O_CLOEXEC, Resolve: unix.RESOLVE_NO_SYMLINKS}

// checkPin checks that this process can open paths as Pin does, with openat2.
func checkPin() error {
	how := pinHow
	fd, err := unix.Openat2(unix.AT_FDCWD, "/", &how)
	if err != nil {
		return fmt.Errorf("filesystem policy requires openat2, to open the paths of its rules: %w", err)
	}
	unix.Close(fd)
	return nil
}

// Pin opens the paths of the filesystem rules of p, in order. Workers of p get them, at PinnedFD and after, instead of
// resolving the paths themselves: a worker that can write where a path leads could otherwise change what the rule of
// every worker after it is for, such as with a symlink to /.
func Pin(p jail.Policy) ([]*os.File, error) {
	var files []*os.File
	for _, rule := range p.Linux.Filesystem {
		// A symbolic link could be replaced by whoever can write where it is, such as a worker, to point the rule
		// somewhere else for the next Runtime.
		how := pinHow
		fd, err := unix.Openat2(unix.AT_FDCWD, rule.Path, &how)
		if err != nil {
			for _, f := range files {
				f.Close()
			}
			if errors.Is(err, unix.ELOOP) {
				err = fmt.Errorf("%w: the path must not contain a symbolic link, use the path it leads to", err)
			}
			return nil, permanent(fmt.Errorf("open the path of filesystem rule %q: %w", rule.Path, err))
		}
		files = append(files, os.NewFile(uintptr(fd), rule.Path))
	}
	return files, nil
}

// rulesetAttr returns the Landlock ruleset of a filesystem policy on abi. Signals to processes outside the worker's
// domain are denied only with TSYNC, which puts every thread in the same domain. Before, each thread is restricted on its
// own, into a domain of its own: a thread could then not signal what another started, such as when os/exec kills a
// command whose Context ended, which would never end.
func rulesetAttr(abi uintptr, restrictUnix bool) unix.LandlockRulesetAttr {
	handled := uint64(readAccess | writeAccess | unix.LANDLOCK_ACCESS_FS_EXECUTE | unix.LANDLOCK_ACCESS_FS_IOCTL_DEV |
		unix.LANDLOCK_ACCESS_FS_MAKE_BLOCK | unix.LANDLOCK_ACCESS_FS_MAKE_CHAR)
	if restrictUnix {
		handled |= unix.LANDLOCK_ACCESS_FS_RESOLVE_UNIX
	}
	attr := unix.LandlockRulesetAttr{Handled_access_fs: handled}
	if abi >= tsyncABI {
		attr.Scoped = unix.LANDLOCK_SCOPE_SIGNAL
	}
	return attr
}

// restrictFilesystem applies rules, whose files are at PinnedFD and after. It closes those descriptors.
func restrictFilesystem(rules []jail.PathRule, restrictUnix bool) error {
	defer func() {
		for i := range rules {
			unix.Close(PinnedFD + i)
		}
	}()
	abi, err := landlockABI(restrictUnix)
	if err != nil {
		return err
	}
	attr := rulesetAttr(abi, restrictUnix)
	size := unsafe.Offsetof(attr.Scoped) + unsafe.Sizeof(attr.Scoped)
	fd, _, errno := unix.Syscall(unix.SYS_LANDLOCK_CREATE_RULESET, uintptr(unsafe.Pointer(&attr)), size, 0)
	if errno != 0 {
		return fmt.Errorf("create Landlock ruleset: %w", errno)
	}
	defer unix.Close(int(fd))
	for i, rule := range rules {
		if err := addPathRule(int(fd), rule, PinnedFD+i); err != nil {
			return fmt.Errorf("add Landlock rule for %q: %w", rule.Path, err)
		}
	}
	if abi >= tsyncABI {
		_, _, errno = unix.Syscall(unix.SYS_LANDLOCK_RESTRICT_SELF, fd, unix.LANDLOCK_RESTRICT_SELF_TSYNC, 0)
	} else {
		_, _, errno = syscall.AllThreadsSyscall(unix.SYS_LANDLOCK_RESTRICT_SELF, fd, 0, 0)
		if errno == unix.ENOTSUP {
			return errors.Permanent(fmt.Errorf("Landlock across threads in a cgo build requires ABI 8 or later: %w", errno))
		}
	}
	if errno != 0 {
		return fmt.Errorf("apply worker Landlock ruleset: %w", errno)
	}
	return nil
}

// addPathRule adds rule for the file at fd.
func addPathRule(ruleset int, rule jail.PathRule, fd int) error {
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return err
	}
	var access uint64
	if rule.Access&jail.Read != 0 {
		access |= readAccess
	}
	if rule.Access&jail.Write != 0 {
		access |= writeAccess
	}
	if rule.Access&jail.Execute != 0 {
		access |= unix.LANDLOCK_ACCESS_FS_EXECUTE
	}
	if rule.Access&jail.DeviceIOCTL != 0 {
		access |= unix.LANDLOCK_ACCESS_FS_IOCTL_DEV
	}
	if rule.Access&jail.ConnectUnix != 0 {
		access |= unix.LANDLOCK_ACCESS_FS_RESOLVE_UNIX
	}
	if st.Mode&unix.S_IFMT != unix.S_IFDIR {
		access &= unix.LANDLOCK_ACCESS_FS_READ_FILE | unix.LANDLOCK_ACCESS_FS_WRITE_FILE |
			unix.LANDLOCK_ACCESS_FS_EXECUTE | unix.LANDLOCK_ACCESS_FS_TRUNCATE |
			unix.LANDLOCK_ACCESS_FS_IOCTL_DEV | unix.LANDLOCK_ACCESS_FS_RESOLVE_UNIX
	}
	attr := unix.LandlockPathBeneathAttr{Allowed_access: access, Parent_fd: int32(fd)}
	_, _, errno := unix.Syscall6(unix.SYS_LANDLOCK_ADD_RULE, uintptr(ruleset), unix.LANDLOCK_RULE_PATH_BENEATH,
		uintptr(unsafe.Pointer(&attr)), 0, 0, 0)
	if errno != 0 {
		return errno
	}
	return nil
}
