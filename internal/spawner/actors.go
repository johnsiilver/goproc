package spawner

import (
	"fmt"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/chans"

	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/internal/call"
	"github.com/johnsiilver/goproc/internal/wire"
)

// maxExits is how many exited processes the Spawner remembers the exit of. A process asks for that when the stream to
// an actor broke, which is right after the process died, so only the latest ones matter.
const maxExits = 1024

// Register implements call.Spawner.
func (s *Spawner) Register(ctx context.Context, r wire.Registration) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.actors[r.Addr]; ok {
		return nil
	}
	p, ok := s.procs.Get(r.Addr.Node)
	if !ok {
		return errNoNode(ctx, r.Addr.Node)
	}
	if r.Name != "" {
		if other, ok := s.names[r.Name]; ok {
			return errors.E(ctx, errors.CatProcess, errors.TypeNameTaken, fmt.Errorf("the name %q is taken by %s", r.Name, other))
		}
		s.names[r.Name] = r.Addr
	}
	s.actors[r.Addr] = r.Name
	p.actors++
	return nil
}

// Ended implements call.Spawner.
func (s *Spawner) Ended(ctx context.Context, a wire.Addr) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	name, ok := s.actors[a]
	if !ok {
		return nil
	}
	delete(s.actors, a)
	if name != "" {
		delete(s.names, name)
	}
	if p, ok := s.procs.Get(a.Node); ok {
		p.actors--
	}
	return nil
}

// Lookup implements call.Spawner.
func (s *Spawner) Lookup(ctx context.Context, name string) (wire.Addr, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	a, ok := s.names[name]
	return a, ok, nil
}

// Exited implements call.Spawner.
func (s *Spawner) Exited(ctx context.Context, node uint64) (string, error) {
	p, ok := s.procs.Get(node)
	if !ok {
		// forget() removed it after recording how it exited, if it was ours.
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.exits[node], nil
	}
	if _, r := chans.Get(ctx, p.done); !r.Closed() {
		return "", call.Canceled(ctx)
	}
	return p.exit, nil
}

// forget removes a process and all of its actors, and records how it exited.
func (s *Spawner) forget(p *process) {
	s.mu.Lock()
	defer s.mu.Unlock()

	// s.exited is a ring of the IDs in s.exits, oldest first from s.nextExit once it is full.
	if len(s.exited) < maxExits {
		s.exited = append(s.exited, p.id)
	} else {
		delete(s.exits, s.exited[s.nextExit])
		s.exited[s.nextExit] = p.id
		s.nextExit = (s.nextExit + 1) % maxExits
	}
	s.exits[p.id] = p.exit

	s.procs.Del(p.id)
	for a, name := range s.actors {
		if a.Node != p.id {
			continue
		}
		delete(s.actors, a)
		if name != "" {
			delete(s.names, name)
		}
	}
}

// serveWatch reports when a process is gone, and how it exited.
func (s *Spawner) serveWatch(conn *wire.Conn, id uint64) {
	ctx, cancel := context.WithCancel(s.ctx)
	defer cancel()
	s.submit(
		func() {
			defer cancel()
			conn.Recv[wire.Ack]() // Nothing is ever sent, so this returns when the watcher is gone.
		},
	)
	if exit, err := s.Exited(ctx, id); err == nil {
		conn.Send(wire.Released{Exit: exit})
	}
}
