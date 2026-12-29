package spawner

import "golang.org/x/sys/unix"

// zombieGroupSignalError reports if err is how signaling a group that holds only exited processes fails. Linux
// signals them without an error.
func zombieGroupSignalError(error) bool { return false }

func waitForExit(pid int) error {
	var info unix.Siginfo
	for {
		err := unix.Waitid(unix.P_PID, pid, &info, unix.WEXITED|unix.WNOWAIT, nil)
		if err != unix.EINTR {
			return err
		}
	}
}
