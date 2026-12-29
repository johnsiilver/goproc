package jailsetup

import (
	"fmt"
	"io"
	"net/netip"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/jail"
	"golang.org/x/sys/unix"
)

type network struct {
	rules                   []jail.NetworkRule
	slirp, nsenter, nft, ip string
	done                    chan struct{}
	exit                    *os.File
}

const tapName = "tap0"

func prepareNetwork(cfg jail.Network) (*network, error) {
	if runtime.GOARCH != "amd64" && runtime.GOARCH != "arm64" {
		return nil, errors.Permanent(fmt.Errorf("network jails are not supported on Linux %s", runtime.GOARCH))
	}
	n := &network{rules: cfg.Egress}
	if len(n.rules) == 0 {
		return n, nil
	}
	// The helpers are those found when New() first checked a policy: they run with the privileges of this process, so a
	// later change of $PATH must not select others.
	for _, tool := range []struct {
		name string
		path *string
	}{{"slirp4netns", &n.slirp}, {"nsenter", &n.nsenter}, {"nft", &n.nft}} {
		path, ok := detectedTools()[tool.name]
		if !ok {
			return nil, errors.Permanent(fmt.Errorf("network egress requires %s, which was not in $PATH when a policy was first checked", tool.name))
		}
		*tool.path = path
	}
	for _, rule := range n.rules {
		if rule.CIDR.Addr().Is6() {
			path, ok := detectedTools()["ip"]
			if !ok {
				return nil, errors.Permanent(fmt.Errorf("IPv6 network egress requires ip, which was not in $PATH when a policy was first checked"))
			}
			n.ip = path
			break
		}
	}
	return n, nil
}

func (n *network) start(start, lifetime context.Context, pid int, onFailure func(error)) error {
	ns, err := os.Open(fmt.Sprintf("/proc/%d/ns/net", pid))
	if err != nil {
		return fmt.Errorf("open worker network namespace: %w", err)
	}
	defer ns.Close()
	return n.configure(start, lifetime, ns, onFailure)
}

// stop ends slirp4netns, if configure started it, and waits for it.
func (n *network) stop() {
	if n.done != nil {
		n.exit.Close()
		<-n.done
	}
}

// configure sets up the network namespace ns of a worker: it brings up its loopback interface, and for egress rules,
// installs their firewall and connects it with slirp4netns, which runs until lifetime ends or stop is called.
func (n *network) configure(start, lifetime context.Context, ns *os.File, onFailure func(error)) error {
	host, err := os.Stat("/proc/self/ns/net")
	if err != nil {
		return fmt.Errorf("identify parent network namespace: %w", err)
	}
	child, err := ns.Stat()
	if err != nil {
		return fmt.Errorf("identify worker network namespace: %w", err)
	}
	if os.SameFile(host, child) {
		return errors.Permanent(fmt.Errorf("worker does not have a separate network namespace"))
	}
	if err := loopbackUp(ns); err != nil {
		return err
	}
	if len(n.rules) == 0 {
		return nil // No other interface is configured in the new namespace.
	}

	filter := n.inNamespace(start, ns, n.nft, "-f", "-")
	filter.Stdin = strings.NewReader(firewall(n.rules, n.ip != ""))
	if out, err := filter.CombinedOutput(); err != nil {
		return fmt.Errorf("install worker firewall: %w: %s", startError(err), out)
	}

	read, write, err := os.Pipe()
	if err != nil {
		return fmt.Errorf("make slirp4netns readiness pipe: %w", err)
	}
	defer read.Close()
	defer write.Close()
	exitRead, exitWrite, err := os.Pipe()
	if err != nil {
		return fmt.Errorf("make slirp4netns lifetime pipe: %w", err)
	}
	defer exitRead.Close()
	if deadline, ok := start.Deadline(); ok {
		if err := read.SetReadDeadline(deadline); err != nil {
			exitWrite.Close()
			return fmt.Errorf("set slirp4netns start deadline: %w", err)
		}
	}
	stop := context.AfterFunc(start, func() { read.Close() })
	defer stop()
	args := []string{"--configure", "--disable-host-loopback", "--disable-dns", "--enable-sandbox", "--enable-seccomp",
		"--ready-fd=3", "--exit-fd=5", "--netns-type=path"}
	if n.ip != "" {
		args = append(args, "--enable-ipv6")
	}
	cmd := exec.CommandContext(lifetime, n.slirp, append(args, "/proc/self/fd/4", tapName)...)
	// Go makes mounts recursively private when unsharing. slirp4netns only makes / private, not a separately mounted /tmp.
	// It is in a process group of its own, as the worker is in a session of its own: Ctrl-C in a terminal would otherwise
	// end it, and with it the worker, while the parent shuts down gracefully.
	cmd.SysProcAttr = &syscall.SysProcAttr{Unshareflags: unix.CLONE_NEWNS, Setpgid: true}
	cmd.ExtraFiles = []*os.File{write, ns, exitRead}
	// slirp4netns reports its progress for every worker; what it said last explains a failure.
	output := &tail{}
	cmd.Stdout, cmd.Stderr = output, output
	if err := cmd.Start(); err != nil {
		exitWrite.Close()
		return fmt.Errorf("start slirp4netns: %w", startError(err))
	}
	write.Close()
	n.exit = exitWrite
	n.done = make(chan struct{})
	context.Pool(lifetime).Default().Submit(context.WithoutCancel(lifetime), func() {
		defer close(n.done)
		err := cmd.Wait()
		if lifetime.Err() == nil {
			if err == nil {
				err = fmt.Errorf("unexpected clean exit")
			}
			onFailure(fmt.Errorf("slirp4netns exited: %w%s", err, output))
		}
	})
	var ready [1]byte
	if _, err := io.ReadFull(read, ready[:]); err != nil {
		if errors.Is(err, io.EOF) {
			// It exited: what it said is copied by the time it is waited for.
			select {
			case <-n.done:
			case <-time.After(time.Second):
			}
		}
		return fmt.Errorf("wait for slirp4netns readiness: %w%s", err, output)
	}
	if ready[0] != 1 && ready[0] != '1' {
		return fmt.Errorf("invalid slirp4netns readiness byte: %d", ready[0])
	}
	if n.ip != "" {
		// slirp4netns's ready FD does not wait for IPv6 SLAAC. Use a static address and its default IPv6 gateway.
		for _, args := range [][]string{
			{"-6", "address", "add", "fd00::100/64", "dev", tapName, "nodad"},
			{"-6", "route", "replace", "default", "via", "fd00::2", "dev", tapName},
		} {
			if out, err := n.inNamespace(start, ns, n.ip, args...).CombinedOutput(); err != nil {
				return fmt.Errorf("configure worker IPv6: %w: %s", startError(err), out)
			}
		}
	}
	return nil
}

// probeEgress sets up a network namespace of its own as for a policy with egress rules, IPv6 ones too with ipv6, to
// report what keeps that from working that the other checks do not find, such as a slirp4netns too old for the options
// it is given, or whose sandbox needs directories that a minimal container does not have, a kernel without nf_tables,
// or IPv6 being disabled.
func probeEgress(ipv6 bool) error {
	rules := []jail.NetworkRule{{CIDR: netip.MustParsePrefix("192.0.2.0/24"), Protocol: jail.TCP, Port: 80}}
	if ipv6 {
		rules = append(rules, jail.NetworkRule{CIDR: netip.MustParsePrefix("2001:db8::/32"), Protocol: jail.UDP, Port: 53})
	}
	n, err := prepareNetwork(jail.Network{Egress: rules})
	if err != nil {
		return err
	}
	ns, err := newNetNamespace()
	if err != nil {
		return fmt.Errorf("probe network egress: %w", err)
	}
	defer ns.Close()
	start, cancel := context.WithTimeout(context.Background(), probeTimeout)
	defer cancel()
	lifetime, end := context.WithCancel(context.Background())
	defer end()
	err = n.configure(start, lifetime, ns, func(error) {})
	end() // Ends slirp4netns also if it did not report that it was ready, so stop() does not wait for it forever.
	n.stop()
	return egressProbeError(start, err)
}

// egressProbeError is what probeEgress reports for err, from setting up egress rules within start. Reading what
// slirp4netns reports has the deadline of start, which it may reach before start is ended.
func egressProbeError(start context.Context, err error) error {
	switch {
	case err == nil:
		return nil
	case start.Err() != nil, errors.Is(err, os.ErrDeadlineExceeded):
		return fmt.Errorf("probe of network egress: %w", errProbeTimeout)
	}
	return fmt.Errorf("network egress rules cannot be set up on this host: %w", err)
}

// probeTimeout limits how long a probe of the host may take. Tests change it.
var probeTimeout = 10 * time.Second

// newNetNamespace makes a network namespace, which lasts while the returned file is open.
func newNetNamespace() (ns *os.File, err error) {
	onLockedThread(func() bool {
		self, e := os.Open("/proc/thread-self/ns/net")
		if e != nil {
			err = e
			return true
		}
		defer self.Close()
		if e := unix.Unshare(unix.CLONE_NEWNET); e != nil {
			err = fmt.Errorf("make a network namespace: %w", e)
			return true
		}
		ns, err = os.Open("/proc/thread-self/ns/net")
		return unix.Setns(int(self.Fd()), unix.CLONE_NEWNET) == nil
	})
	return ns, err
}

// onLockedThread runs f on a goroutine locked to a thread that is not the main thread of the process, and ends that
// thread afterwards unless f returns true: f may change what namespace the thread is in, which, if it cannot change
// back, must not be used for other goroutines. Go never ends the main thread, which would stay in that namespace,
// along with /proc/self/ns, which is its own.
func onLockedThread(f func() (reusable bool)) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		runtime.LockOSThread()
		if unix.Gettid() == unix.Getpid() {
			onLockedThread(f) // On another thread, as this goroutine keeps the main thread until it returns.
			runtime.UnlockOSThread()
			return
		}
		if f() {
			runtime.UnlockOSThread()
		}
	}()
	<-done
}

// tail keeps the last tailSize bytes written to it.
type tail struct {
	mu sync.Mutex
	b  []byte
}

const tailSize = 4096

func (t *tail) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.b = append(t.b, p...)
	if over := len(t.b) - tailSize; over > 0 {
		t.b = append(t.b[:0], t.b[over:]...)
	}
	return len(p), nil
}

// String returns what was written, on a line of its own, or "".
func (t *tail) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if out := strings.TrimSpace(string(t.b)); out != "" {
		return ":\n" + out
	}
	return ""
}

// loopbackUp brings up the loopback interface of the network namespace ns, which starts down, so that a worker can
// reach itself, as a program that talks to a server it starts does.
func loopbackUp(ns *os.File) (err error) {
	onLockedThread(func() bool {
		self, e := os.Open("/proc/thread-self/ns/net")
		if e != nil {
			err = fmt.Errorf("open network namespace of this thread: %w", e)
			return true
		}
		defer self.Close()
		if e := unix.Setns(int(ns.Fd()), unix.CLONE_NEWNET); e != nil {
			err = fmt.Errorf("enter worker network namespace: %w", e)
			return true
		}
		err = setUp("lo")
		// A user namespace that does not own the namespace of this process may not return to it.
		return unix.Setns(int(self.Fd()), unix.CLONE_NEWNET) == nil
	})
	return err
}

// setUp brings up the interface name in the network namespace of the calling thread.
func setUp(name string) error {
	fd, err := unix.Socket(unix.AF_INET, unix.SOCK_DGRAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("bring up %s: %w", name, err)
	}
	defer unix.Close(fd)
	ifr, err := unix.NewIfreq(name)
	if err != nil {
		return fmt.Errorf("bring up %s: %w", name, err)
	}
	if err := unix.IoctlIfreq(fd, unix.SIOCGIFFLAGS, ifr); err != nil {
		return fmt.Errorf("read flags of %s: %w", name, err)
	}
	ifr.SetUint16(ifr.Uint16() | unix.IFF_UP)
	if err := unix.IoctlIfreq(fd, unix.SIOCSIFFLAGS, ifr); err != nil {
		return fmt.Errorf("bring up %s: %w", name, err)
	}
	return nil
}

func (n *network) inNamespace(ctx context.Context, ns *os.File, tool string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, n.nsenter, append([]string{"--net=/proc/self/fd/3", "--", tool}, args...)...)
	cmd.ExtraFiles = []*os.File{ns}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true} // Not ended by Ctrl-C while it configures a worker.
	return cmd
}

func firewall(rules []jail.NetworkRule, ipv6 bool) string {
	var b strings.Builder
	b.WriteString(`table inet goproc {
 chain ingress {
  type filter hook input priority filter; policy drop;
  iif lo accept
  ct state { established, related } ct mark 1 accept
`)
	if ipv6 {
		b.WriteString("  ip6 hoplimit 255 icmpv6 type { nd-neighbor-solicit, nd-neighbor-advert } accept\n")
	}
	b.WriteString(` }
 chain egress {
  type filter hook output priority filter; policy drop;
  oif lo accept
  ct state { established, related } ct mark 1 accept
`)
	if ipv6 {
		b.WriteString("  ip6 hoplimit 255 icmpv6 type { nd-neighbor-solicit, nd-neighbor-advert } accept\n")
	}
	for _, r := range rules {
		family := "ip6"
		if r.CIDR.Addr().Is4() {
			family = "ip"
		}
		fmt.Fprintf(&b, "  %s daddr %s %s dport %d", family, r.CIDR, r.Protocol, r.Port)
		if r.LastPort != 0 && r.LastPort != r.Port {
			fmt.Fprintf(&b, "-%d", r.LastPort)
		}
		b.WriteString(" ct state new ct mark set 1 accept\n")
	}
	b.WriteString(" }\n chain transit {\n  type filter hook forward priority filter; policy drop;\n }\n}\n")
	return b.String()
}

func restrictProcess(network, filesystem bool) error {
	if network {
		if os.Geteuid() == 0 {
			return errors.Permanent(fmt.Errorf("network jail requires a non-root worker without capabilities"))
		}
		if err := checkNoCapabilities(); err != nil {
			return permanent(fmt.Errorf("network jail requires a non-root worker without capabilities: %w", err))
		}
	}
	return restrictThreads(network, filesystem)
}
