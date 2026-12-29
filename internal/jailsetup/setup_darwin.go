package jailsetup

import (
	"fmt"
	"os"
	"os/exec"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/jail"
)

type Launch struct{}

func Prepare(_ *exec.Cmd, p jail.Policy) (*Launch, error) {
	if !p.IsZero() {
		return nil, errors.Permanent(fmt.Errorf("worker jails are not supported on macOS"))
	}
	return &Launch{}, nil
}

func (*Launch) Start(context.Context, context.Context, int, func(error)) error { return nil }
func (*Launch) Close() error                                                   { return nil }
func (*Launch) Kill() error                                                    { return nil }

func (c Child) Apply() error {
	if c.Enabled {
		return errors.Permanent(fmt.Errorf("worker jails are not supported on macOS"))
	}
	return nil
}

// Support is what this host supports of jail policies: nothing on macOS.
type Support struct{}

// Check reports everything that keeps p from running on this host.
func Check(p jail.Policy, _ time.Duration) error { return Support{}.Check(p) }

// Check reports everything that keeps p from running on a host with s.
func (Support) Check(p jail.Policy) error {
	if !p.IsZero() {
		return errors.Permanent(fmt.Errorf("worker jails are not supported on macOS"))
	}
	return nil
}

// Pin opens the paths of the filesystem rules of p. Jails are not supported on macOS, so there are none to open.
func Pin(jail.Policy) ([]*os.File, error) { return nil, nil }
