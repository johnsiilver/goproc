// Package jailsetup applies worker jail policies.
package jailsetup

import (
	"fmt"
	"syscall"

	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/jail"
)

// LaunchError marks failures that repeating the same configuration will not fix. Resource pressure, timeouts
// and helper failures are not in this list: a subsequent worker can still start successfully.
func LaunchError(err error) error {
	if errors.Is(err, syscall.EACCES) || errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.ENOSYS) ||
		errors.Is(err, syscall.EOPNOTSUPP) || errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.E2BIG) {
		return errors.Permanent(err)
	}
	return err
}

// Exhausted reports if err is from running out of descriptors or kernel memory, which is temporary.
func Exhausted(err error) bool {
	return errors.Is(err, syscall.EMFILE) || errors.Is(err, syscall.ENFILE) || errors.Is(err, syscall.ENOBUFS) ||
		errors.Is(err, syscall.ENOMEM)
}

// errProbeTimeout marks a probe of the host that did not finish in time, as on a host too busy for it, which is temporary.
var errProbeTimeout = errors.New("timed out")

// errProbeEnded marks a probe of the host whose process was ended before it found out, as by the OOM killer.
var errProbeEnded = errors.New("ended before it finished")

// errStartDescriptors marks starting a process failing with EBADF, which Go's fork does where the descriptors that it
// moves reach RLIMIT_NOFILE, see startError.
var errStartDescriptors = errors.New("descriptors ran out")

// startError is err of starting a process, marked as running out of descriptors if it is EBADF. EBADF elsewhere is not
// temporary.
func startError(err error) error {
	if errors.Is(err, syscall.EBADF) {
		return fmt.Errorf("%w (%w)", err, errStartDescriptors)
	}
	return err
}

// temporary reports if err may not happen again: running out of descriptors, memory, processes (EAGAIN) or space
// (ENOSPC, as for cgroups or namespaces), which LaunchError does not mark permanent either, or a probe timing out or
// being ended.
func temporary(err error) bool {
	return Exhausted(err) || errors.Is(err, syscall.EAGAIN) || errors.Is(err, syscall.ENOSPC) ||
		errors.Is(err, errProbeTimeout) || errors.Is(err, errProbeEnded) || errors.Is(err, errStartDescriptors)
}

// permanent marks err as permanent, unless it is temporary.
func permanent(err error) error {
	if temporary(err) {
		return err
	}
	return errors.Permanent(err)
}

// PinnedFD is the descriptor of the path of the first filesystem rule in a worker, see Pin(). The others follow.
const PinnedFD = 4

// Child holds the portion of a policy applied or checked after exec, before a worker reports itself ready.
type Child struct {
	Enabled bool
	// Filesystem are the rules of the policy. A worker does not resolve their paths: rule i is for the file that the
	// parent pinned at descriptor PinnedFD+i.
	Filesystem          []jail.PathRule
	RestrictUnixSockets bool
	Network             bool
	Identity            jail.Identity `json:",omitzero"`
}

func ChildPolicy(p jail.Policy) Child {
	if p.IsZero() {
		return Child{}
	}
	l := p.Linux
	return Child{Enabled: true, Filesystem: l.Filesystem, RestrictUnixSockets: l.RestrictUnixSockets, Network: !l.Network.IsZero(), Identity: l.Identity}
}
