// Package jail defines optional worker restrictions for goproc.
package jail

import (
	"fmt"
	"net/netip"
	"path/filepath"
	"runtime"
	"slices"
	"time"
)

// Policy configures a worker jail. Set the field for the operating system running the worker.
// An unsupported or empty policy is an error.
type Policy struct {
	Linux Linux
}

// IsZero reports whether the policy has no configured restrictions.
func (p Policy) IsZero() bool { return p.Linux.IsZero() }

// Linux configures Linux worker restrictions. These controls are not a complete sandbox for hostile code.
type Linux struct {
	// Filesystem enables a Landlock allowlist. Nil leaves filesystem access unchanged; a non-nil empty slice
	// denies all access covered by the ruleset. Rules are additive and apply to the subtree of a directory.
	// Landlock does not restrict already open files or metadata operations such as stat. On Landlock ABI 8 or later,
	// this also scopes signals to processes inside the worker's Landlock domain or its descendants; on ABI 6 and 7, where
	// each thread of a worker is restricted on its own, it does not, as threads could not signal what others started.
	// It does not scope abstract Unix sockets; use a separate network namespace for abstract socket isolation.
	// Requires Landlock ABI 6 or later; cgo builds require ABI 8 or later.
	Filesystem []PathRule
	// RestrictUnixSockets also denies connecting to pathname Unix sockets unless allowed with ConnectUnix.
	// Requires a non-nil Filesystem and Landlock ABI 9 or later.
	RestrictUnixSockets bool
	// Network isolates and filters IP traffic. The zero value leaves networking unchanged.
	Network Network
	// Resources limits each worker and its descendants together. A dedicated worker serves one Go() call or one
	// Stream(), so the limit is per call. With WithShared(n), each of the n processes gets the same limit, shared by
	// the calls running in it. Nested calls run in their own workers, each with its own limit.
	// The zero value leaves resource limits unchanged.
	Resources Resources
	// Identity launches the worker with these credentials. The zero value keeps the parent's credentials,
	// even if UID and GID were explicitly set to zero.
	Identity Identity
}

// IsZero reports whether no Linux restrictions were configured.
func (l Linux) IsZero() bool {
	return l.Filesystem == nil && !l.RestrictUnixSockets && l.Network.IsZero() && l.Resources.IsZero() && l.Identity.IsZero()
}

// Identity selects a non-root Linux user and group. Names are resolved in the parent when the policy is registered.
// Supplementary groups are cleared.
// The parent must have permission to change credentials and signal the resulting worker (CAP_KILL if otherwise
// required). The user must be allowed to execute the file of the program, and its UID and GID must be mapped in the
// user namespace of the parent, if it runs in one. The worker starts in / with no inherited environment.
// Its stdout and stderr are pipes whose output the parent copies to its own; stdin is empty.
type Identity struct {
	// User is the account name. Set User or UID, not both.
	User string
	UID  uint32
	// Group overrides the account's primary group by name. Set at most one of Group and GID.
	// When User is set, omitting both selects that account's primary group.
	Group string
	GID   uint32
}

// IsZero reports whether no user or group was specified.
func (i Identity) IsZero() bool { return i == (Identity{}) }

// Network starts the worker in its own network namespace, with no unsolicited inbound IP traffic.
// A non-nil empty allowlist gives the worker no IP connectivity. A non-empty allowlist requires slirp4netns, nsenter,
// nft, and kernel nftables support; IPv6 egress also requires ip from iproute2. The parent needs permission to
// create and configure network namespaces (CAP_SYS_ADMIN and CAP_NET_ADMIN), and the worker must be unprivileged and
// non-root on Linux amd64 or arm64. The worker has its own loopback interface, and may only make Unix, IPv4 and IPv6
// sockets: netlink, which lists interfaces, is denied. Pathname Unix sockets are not covered by IP rules. A network-only policy does not isolate a worker from
// the parent or the host filesystem. Use a separate Identity and a Filesystem policy when those limits are needed.
type Network struct {
	// Egress allows outbound TCP or UDP to the specified CIDRs and destination ports, and their replies.
	// Nil leaves networking unchanged; a non-nil empty slice denies all IP traffic. When decoding JSON into
	// a fresh Network, use [] rather than null or an omitted field to deny all IP traffic.
	// DNS is not implicitly allowed, and no inbound ports are forwarded.
	Egress []NetworkRule
}

// IsZero reports whether the egress allowlist is nil. A non-nil empty allowlist is a restriction.
func (n Network) IsZero() bool { return n.Egress == nil }

// NetworkRule allows a protocol and destination port or port range within a CIDR.
type NetworkRule struct {
	CIDR     netip.Prefix
	Protocol Protocol
	Port     uint16
	// LastPort is the inclusive upper bound. Zero means only Port.
	LastPort uint16
}

// Protocol is a transport protocol supported by NetworkRule.
type Protocol string

const (
	TCP Protocol = "tcp"
	UDP Protocol = "udp"
)

// Resources configures a cgroup v2 for each worker. The limits are for each worker, not for all the workers of the
// policy together; to bound those, set limits on Parent. If the parent is forcibly killed, it may leave its goproc-*
// cgroups behind. The operator of the delegated parent directory must clean them up after confirming they are unused.
type Resources struct {
	// Parent is the absolute path to a delegated cgroup v2 directory. The caller must be allowed to create
	// a child cgroup, configure the requested controllers, and launch the worker directly into it with clone3, which
	// also needs writing to cgroup.procs of the nearest cgroup above both Parent and the caller's own. If the hierarchy is
	// mounted with nsdelegate, as systemd does, Parent must be in the caller's cgroup namespace. It needs Linux 5.14.
	// Enable the requested controllers in the parent's cgroup.subtree_control. For isolation, workers must not
	// be allowed to change their limits or migrate out of their cgroup.
	Parent string
	// CPUQuota is the total CPU time available per 100 ms of elapsed time. Zero leaves the CPU quota unchanged.
	// For example, 50 ms allows half a CPU, and 200 ms allows two CPUs. A nonzero quota must be at least 1 ms, and at
	// most 2^44-1 µs (about 203 days), the most that cpu.max takes; one of more CPUs than the host has, or than Parent
	// allows, limits nothing more.
	CPUQuota time.Duration
	// MemoryMaxBytes is the memory.max limit in bytes. Zero leaves the limit unchanged. This does not limit swap.
	MemoryMaxBytes int64
	// Processes is the pids.max limit: how many processes and threads the worker and what it starts can have at once.
	// Zero leaves the limit unchanged. A Go worker needs some threads of its own, so allow a few dozen at least. It
	// cannot be more than 4194304, the most processes Linux allows.
	Processes int64
}

// maxProcesses is PID_MAX_LIMIT on 64-bit Linux, the largest limit that pids.max takes.
const maxProcesses = 4 << 20

// maxCPUQuota is the largest quota that cpu.max takes, 2^44-1 µs.
const maxCPUQuota = (1<<44 - 1) * time.Microsecond

// IsZero reports whether no resource settings were specified.
func (r Resources) IsZero() bool { return r == (Resources{}) }

// PathRule allows Access at Path. goproc.New() opens Path, which must exist then, and every worker gets the file it
// opened: a worker that replaces what is at Path, such as with a symlink, does not change the rule of later workers.
// Neither does anyone else, so a rule for a file that is replaced, such as by an atomic rename, keeps allowing the
// old file. Make rules for the directories of files that are replaced. Path must not contain a symbolic link, which
// whoever can write where it is could point elsewhere for the next Runtime: use the path that it leads to.
type PathRule struct {
	Path   string
	Access Access
}

// Access is a combination of Landlock filesystem permissions.
type Access uint8

const (
	// Read allows reading files and listing directories.
	Read Access = 1 << iota
	// Write allows modifying and truncating files and changing directory entries, except for creating device nodes.
	Write
	// Execute allows executing files.
	Execute
	// DeviceIOCTL allows ioctl operations on device files.
	DeviceIOCTL
	// ConnectUnix allows connecting to pathname Unix sockets. Requires RestrictUnixSockets.
	ConnectUnix
)

// Snapshot checks the policy, resolves identity names to numeric IDs, and makes a copy independent of the
// caller's configuration.
func (p Policy) Snapshot() (Policy, error) {
	if runtime.GOOS != "linux" {
		return Policy{}, fmt.Errorf("no supported jail policy for %s", runtime.GOOS)
	}
	l := p.Linux
	if l.IsZero() {
		return Policy{}, fmt.Errorf("Linux jail has no restrictions")
	}
	if l.RestrictUnixSockets && l.Filesystem == nil {
		return Policy{}, fmt.Errorf("restricting pathname Unix sockets requires a filesystem allowlist")
	}
	l.Filesystem = slices.Clone(l.Filesystem)
	access := Read | Write | Execute | DeviceIOCTL
	if l.RestrictUnixSockets {
		access |= ConnectUnix
	}
	for _, rule := range l.Filesystem {
		if !filepath.IsAbs(rule.Path) || rule.Access == 0 || rule.Access & ^access != 0 {
			return Policy{}, fmt.Errorf("invalid Landlock rule for %q: require an absolute path and valid access", rule.Path)
		}
	}
	if !l.Network.IsZero() {
		l.Network.Egress = slices.Clone(l.Network.Egress)
		for i, r := range l.Network.Egress {
			switch {
			case !r.CIDR.IsValid() || r.CIDR.Addr().Is4In6():
				return Policy{}, fmt.Errorf("egress rule %d needs an IPv4 or IPv6 CIDR", i)
			case r.Protocol != TCP && r.Protocol != UDP:
				return Policy{}, fmt.Errorf("egress rule %d needs TCP or UDP", i)
			case r.Port == 0 || r.LastPort != 0 && r.LastPort < r.Port:
				return Policy{}, fmt.Errorf("egress rule %d needs a valid destination port or port range", i)
			}
			l.Network.Egress[i].CIDR = r.CIDR.Masked()
		}
	}
	if r := l.Resources; !r.IsZero() {
		switch {
		case !filepath.IsAbs(r.Parent):
			return Policy{}, fmt.Errorf("cgroup parent must be an absolute path")
		case r.CPUQuota < 0 || r.CPUQuota > 0 && (r.CPUQuota < time.Millisecond || r.CPUQuota%time.Microsecond != 0):
			return Policy{}, fmt.Errorf("CPU quota must be zero or a whole number of microseconds of at least 1 ms")
		case r.CPUQuota > maxCPUQuota:
			return Policy{}, fmt.Errorf("CPU quota cannot be more than %v, the most that cgroups take", maxCPUQuota)
		case r.MemoryMaxBytes < 0 || r.Processes < 0:
			return Policy{}, fmt.Errorf("cgroup memory and process limits cannot be negative")
		case r.Processes > maxProcesses:
			return Policy{}, fmt.Errorf("cgroup process limit cannot be more than %d", maxProcesses)
		case r.CPUQuota == 0 && r.MemoryMaxBytes == 0 && r.Processes == 0:
			return Policy{}, fmt.Errorf("cgroup needs a CPU quota, memory limit or process limit")
		}
	}
	if !l.Identity.IsZero() {
		i, err := l.Identity.resolve()
		if err != nil {
			return Policy{}, err
		}
		l.Identity = i
	}
	return Policy{Linux: l}, nil
}
