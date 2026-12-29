// Package sock provides the Unix sockets that goproc processes talk over, and the multiplexed sessions on them. Only
// processes of the same user can connect.
package sock

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/retry/exponential"
	"golang.org/x/sys/unix"

	"github.com/johnsiilver/goproc/errors"
)

// maxPath is the longest usable socket path. The address has room for len(Path) bytes, 104 on darwin and 108 on linux,
// and the syscall package refuses a path that does not leave room for a trailing NUL.
const maxPath = len(unix.RawSockaddrUnix{}.Path) - 1

// tempSuffix is the longest name that os.MkdirTemp() gives a directory for the pattern "goproc-": the random part is a
// uint32 in decimal.
const tempSuffix = "goproc-4294967295"

// Spawner returns the path of the spawner's socket in dir.
func Spawner(dir string) string {
	return filepath.Join(dir, "spawner.sock")
}

// Node returns the path of the socket of the node with this id in dir.
func Node(dir string, id uint64) string {
	return filepath.Join(dir, fmt.Sprintf("n%d.sock", id))
}

// MkdirTemp creates a directory for sockets that only this user can access. If parent is empty, the system's temporary
// directory is used, or /tmp if that is too long to hold socket paths.
func MkdirTemp(parent string) (string, error) {
	if parent != "" {
		return mkdirTemp(parent)
	}
	dir, err := mkdirTemp(os.TempDir())
	if err != nil {
		return mkdirTemp("/tmp")
	}
	return dir, nil
}

// CheckParent returns an error if parent cannot hold the directory for sockets: it does not exist, is not a directory,
// or its path is too long for the socket paths in it. Such a parent never works, unlike one where creating the
// directory fails for a reason that can pass.
func CheckParent(parent string) error {
	abs, err := filepath.Abs(parent)
	if err != nil {
		return err
	}
	fi, err := os.Stat(abs)
	switch {
	case err != nil:
		return err
	case !fi.IsDir():
		return fmt.Errorf("%s is not a directory", abs)
	}
	if longest := Node(filepath.Join(abs, tempSuffix), 1<<64-1); len(longest) > maxPath {
		return fmt.Errorf("directory %q is too long for socket paths: they need up to %d characters, the limit is %d", abs, len(longest), maxPath)
	}
	return nil
}

func mkdirTemp(parent string) (string, error) {
	parent, err := filepath.Abs(parent) // Children may run with a different working directory.
	if err != nil {
		return "", err
	}
	dir, err := os.MkdirTemp(parent, "goproc-") // Creates with mode 0700.
	if err != nil {
		return "", err
	}
	if longest := Node(dir, 1<<64-1); len(longest) > maxPath {
		os.Remove(dir)
		return "", fmt.Errorf("directory %q is too long for socket paths: need %d characters, limit is %d", parent, len(longest), maxPath)
	}
	return dir, nil
}

// Listener accepts connections from processes of the same user.
type Listener struct {
	l *net.UnixListener
}

// Listen listens on the socket at path.
func Listen(path string) (*Listener, error) {
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return nil, err
	}
	return &Listener{l: l}, nil
}

// Accept returns the next connection. Connections from other users are dropped. An error means the Listener is closed
// or broken.
func (l *Listener) Accept() (*Conn, error) {
	for {
		c, err := l.l.AcceptUnix()
		if err != nil {
			return nil, err
		}
		uid, err := peerUID(c)
		if err != nil || uid != os.Geteuid() {
			c.Close()
			continue
		}
		return Connected(c), nil
	}
}

// Close closes the Listener and removes the socket.
func (l *Listener) Close() error {
	return l.l.Close()
}

// dialTimeout limits how long Dial() keeps trying.
const dialTimeout = 10 * time.Second

var dialBackoff = exponential.Must(
	exponential.New(
		exponential.WithPolicy(
			exponential.Policy{InitialInterval: time.Millisecond, Multiplier: 2, RandomizationFactor: 0.5, MaxInterval: 100 * time.Millisecond},
		),
	),
)

// Dial connects to the socket at path. A refused connection is retried, because that is temporary: either the queue of
// the listener is full, or its process died and the socket is about to be removed. So is running out of descriptors or
// memory. If the socket does not exist, the
// error is fs.ErrNotExist.
func Dial(ctx context.Context, path string) (*net.UnixConn, error) {
	ctx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()

	var conn *net.UnixConn
	err := dialBackoff.Retry(
		ctx,
		func(ctx context.Context, r exponential.Record) error {
			d := net.Dialer{}
			c, err := d.DialContext(ctx, "unix", path)
			switch {
			case err == nil:
				conn = c.(*net.UnixConn)
				return nil
			case errors.Is(err, unix.ECONNREFUSED) || errors.Is(err, unix.EAGAIN) || Exhausted(err):
				return err
			}
			return errors.Permanent(err)
		},
	)
	if err != nil {
		return nil, err
	}
	return conn, nil
}

// Exhausted reports if err is from running out of descriptors or kernel memory, which is temporary.
func Exhausted(err error) bool {
	return errors.Is(err, unix.EMFILE) || errors.Is(err, unix.ENFILE) || errors.Is(err, unix.ENOBUFS) ||
		errors.Is(err, unix.ENOMEM)
}
