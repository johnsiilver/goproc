package jailsetup

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/jail"
	"golang.org/x/sys/unix"
)

type cgroup struct {
	path string
	dir  *os.File
	kill *os.File
}

func newCgroup(r jail.Resources) (_ *cgroup, err error) {
	var fs unix.Statfs_t
	if err := unix.Statfs(r.Parent, &fs); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			err = errors.Permanent(err)
		}
		return nil, fmt.Errorf("inspect cgroup parent: %w", err)
	}
	if fs.Type != unix.CGROUP2_SUPER_MAGIC {
		return nil, errors.Permanent(fmt.Errorf("cgroup parent %q is not on cgroup v2", r.Parent))
	}
	path, err := os.MkdirTemp(r.Parent, "goproc-")
	if err != nil {
		return nil, fmt.Errorf("create worker cgroup: %w", err)
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, removeCgroup(path))
		}
	}()
	if r.CPUQuota != 0 {
		if err := writeControl(path, "cpu.max", fmt.Sprintf("%d 100000", r.CPUQuota.Microseconds())); err != nil {
			return nil, err
		}
	}
	if r.MemoryMaxBytes != 0 {
		if err := writeControl(path, "memory.max", strconv.FormatInt(r.MemoryMaxBytes, 10)); err != nil {
			return nil, err
		}
	}
	if r.Processes != 0 {
		if err := writeControl(path, "pids.max", strconv.FormatInt(r.Processes, 10)); err != nil {
			return nil, err
		}
	}
	dir, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open worker cgroup: %w", err)
	}
	// Verify cleanup is available without marking the cgroup for a kill before clone3 places the worker in it.
	kill, err := os.OpenFile(filepath.Join(path, "cgroup.kill"), os.O_WRONLY, 0)
	if err != nil {
		dir.Close()
		if errors.Is(err, os.ErrNotExist) {
			err = errors.Permanent(err)
		}
		return nil, fmt.Errorf("open cgroup.kill: %w", err)
	}
	return &cgroup{path: path, dir: dir, kill: kill}, nil
}

func writeControl(path, control, value string) error {
	f, err := os.OpenFile(filepath.Join(path, control), os.O_WRONLY, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			err = errors.Permanent(err)
		}
		return fmt.Errorf("open cgroup %s: %w", control, err)
	}
	_, err = f.WriteString(value)
	if err := errors.Join(err, f.Close()); err != nil {
		return fmt.Errorf("write cgroup %s: %w", control, err)
	}
	return nil
}

func (g *cgroup) terminate() error {
	_, err := g.kill.WriteString("1")
	if err != nil {
		return fmt.Errorf("kill processes in worker cgroup: %w", err)
	}
	return nil
}

func (g *cgroup) close() error {
	return errors.Join(g.dir.Close(), g.terminate(), g.kill.Close(), removeCgroup(g.path))
}

func removeCgroup(path string) error {
	deadline := time.Now().Add(time.Second)
	for {
		err := os.Remove(path)
		switch {
		case err == nil, errors.Is(err, os.ErrNotExist):
			return nil
		case !errors.Is(err, unix.EBUSY), time.Now().After(deadline):
			return fmt.Errorf("remove worker cgroup: %w", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
