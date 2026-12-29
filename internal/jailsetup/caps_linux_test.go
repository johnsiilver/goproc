package jailsetup

import (
	"errors"
	"net/netip"
	"os"
	"slices"
	"syscall"
	"testing"

	goerrors "github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/internal/wire"
	"github.com/johnsiilver/goproc/jail"
	"golang.org/x/sys/unix"
)

// TestConstructorEnv checks that the variable the C constructor in caps_cgo_linux.go reads says if a worker is jailed.
func TestConstructorEnv(t *testing.T) {
	if env := (wire.Env{Jail: "x", Jailed: true}).Environ(); !slices.Contains(env, "GOPROC_JAILED=1") {
		t.Errorf("TestConstructorEnv: wire.Env.Environ() = %v, want it to contain GOPROC_JAILED=1", env)
	}
	if env := (wire.Env{Jail: "x"}).Environ(); slices.Contains(env, "GOPROC_JAILED=1") {
		t.Errorf("TestConstructorEnv: wire.Env.Environ() of a worker without a jail = %v, want no GOPROC_JAILED=1", env)
	}
}

// exhaustDescriptors lowers the limit of open files and opens files until there are no descriptors left, until the test
// ends. A test that uses it must not be parallel.
func exhaustDescriptors(t *testing.T) {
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
	t.Cleanup(func() {
		for _, f := range files {
			f.Close()
		}
		syscall.Setrlimit(syscall.RLIMIT_NOFILE, &orig)
	})
	for {
		f, err := os.Open(os.DevNull)
		if err != nil {
			return
		}
		files = append(files, f)
	}
}

// TestPinIsTemporaryWhenOutOfDescriptors checks that running out of descriptors does not make a policy look invalid.
func TestPinIsTemporaryWhenOutOfDescriptors(t *testing.T) {
	exhaustDescriptors(t)
	pins, err := Pin(jail.Policy{Linux: jail.Linux{Filesystem: []jail.PathRule{{Path: "/", Access: jail.Read}}}})
	for _, f := range pins {
		f.Close()
	}
	if err == nil {
		t.Fatal("Pin() without descriptors: got err == nil, want an error")
	}
	if errors.Is(err, goerrors.ErrPermanent) {
		t.Errorf("Pin() without descriptors: got permanent error %s, want a temporary one", err)
	}
}

// TestCheckIsTemporaryWhenOutOfDescriptors checks that running out of descriptors while checking a policy does not make
// it look unsupported.
func TestCheckIsTemporaryWhenOutOfDescriptors(t *testing.T) {
	var fs unix.Statfs_t
	if unix.Statfs("/sys/fs/cgroup", &fs) != nil || fs.Type != unix.CGROUP2_SUPER_MAGIC {
		t.Skip("/sys/fs/cgroup is not cgroup v2")
	}
	host := Support{Seccomp: nil}
	policy := jail.Policy{Linux: jail.Linux{Resources: jail.Resources{Parent: "/sys/fs/cgroup", MemoryMaxBytes: 1 << 30}}}
	exhaustDescriptors(t)
	err := host.Check(policy)
	if err == nil {
		t.Fatal("Check() without descriptors: got err == nil, want an error")
	}
	if errors.Is(err, goerrors.ErrPermanent) {
		t.Errorf("Check() without descriptors: got permanent error %s, want a temporary one", err)
	}
}

// TestPinRefusesSymlinks checks that a rule's path cannot lead through a symbolic link. A worker that can write where
// the link is could otherwise point the rule somewhere else, such as at /, for the next Runtime.
func TestPinRefusesSymlinks(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(dir+"/real", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("/", dir+"/link"); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{dir + "/link", dir + "/link/tmp"} {
		pins, err := Pin(jail.Policy{Linux: jail.Linux{Filesystem: []jail.PathRule{{Path: path, Access: jail.Read}}}})
		for _, f := range pins {
			f.Close()
		}
		if err == nil || !errors.Is(err, goerrors.ErrPermanent) {
			t.Errorf("Pin(%q) through a symbolic link: got err == %v, want a permanent error", path, err)
		}
	}
	pins, err := Pin(jail.Policy{Linux: jail.Linux{Filesystem: []jail.PathRule{{Path: dir + "/real", Access: jail.Read}}}})
	if err != nil {
		t.Errorf("Pin() of a directory: got err == %v, want nil", err)
	}
	for _, f := range pins {
		f.Close()
	}
}

// TestNetworkUsesToolsFoundAtStart checks that a worker's network helpers are the ones found when New() first checked a
// policy, and not whatever $PATH leads to later.
func TestNetworkUsesToolsFoundAtStart(t *testing.T) {
	saved := Detected(0)
	t.Cleanup(func() { Host = saved })
	Host.Tools = map[string]string{"slirp4netns": "/start/slirp4netns", "nsenter": "/start/nsenter", "nft": "/start/nft", "ip": "/start/ip"}
	t.Setenv("PATH", t.TempDir())

	rules := []jail.NetworkRule{{CIDR: netip.MustParsePrefix("fd00::/64"), Protocol: jail.TCP, Port: 443}}
	n, err := prepareNetwork(jail.Network{Egress: rules})
	if err != nil {
		t.Fatalf("prepareNetwork(): got err == %v, want nil", err)
	}
	if n.slirp != "/start/slirp4netns" || n.nsenter != "/start/nsenter" || n.nft != "/start/nft" || n.ip != "/start/ip" {
		t.Errorf("prepareNetwork(): got tools %q, %q, %q, %q, want those found at start", n.slirp, n.nsenter, n.nft, n.ip)
	}
}

// TestDetectAgainKeepsTools checks that detecting again, as after a probe timed out, keeps the helpers found the first
// time, also for the probes of egress rules, whatever $PATH leads to now.
func TestDetectAgainKeepsTools(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	kept := map[string]string{"slirp4netns": "/kept/slirp4netns", "nsenter": "/kept/nsenter", "nft": "/kept/nft"}
	s, _ := detect(kept, 0)
	if s.Tools["slirp4netns"] != "/kept/slirp4netns" || s.Mount == nil || s.Egress == nil {
		t.Errorf("detect() with tools found before: got tools %v, Mount set %t, Egress set %t, want those tools and both probes", s.Tools, s.Mount != nil, s.Egress != nil)
	}
}
