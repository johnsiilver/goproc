package spawner

import (
	"syscall"

	"github.com/johnsiilver/goproc/errors"
	"golang.org/x/sys/unix"
)

// zombieGroupSignalError reports if err is how signaling a group that holds only exited processes fails. macOS fails
// with EPERM, as it cannot signal them. Jails are not supported on macOS, so no member runs as another user, which is
// the other reason for EPERM.
func zombieGroupSignalError(err error) bool {
	return errors.Is(err, syscall.EPERM)
}

func waitForExit(pid int) error {
	kq, err := unix.Kqueue()
	if err != nil {
		return err
	}
	defer unix.Close(kq)
	unix.CloseOnExec(kq)

	var change, event [1]unix.Kevent_t
	unix.SetKevent(&change[0], pid, unix.EVFILT_PROC, unix.EV_ADD|unix.EV_ONESHOT)
	change[0].Fflags = unix.NOTE_EXIT
	for {
		_, err = unix.Kevent(kq, change[:], nil, nil)
		if err != unix.EINTR {
			break
		}
	}
	if err == unix.ESRCH {
		return nil // The process already exited and has not been reaped.
	}
	if err != nil {
		return err
	}
	for {
		n, err := unix.Kevent(kq, nil, event[:], nil)
		if err == unix.EINTR || err == nil && n == 0 {
			continue
		}
		return err
	}
}
