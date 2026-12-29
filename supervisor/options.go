package supervisor

import (
	"fmt"
	"time"

	"github.com/gostdlib/base/context"

	"github.com/johnsiilver/goproc"
	"github.com/johnsiilver/goproc/internal/settings"
)

//go:generate go tool github.com/gostdlib/base/values/generators/stringer -type=Strategy -linecomment

// Strategy says which children to restart when one of them ends.
type Strategy uint8

const (
	// UnknownStrategy indicates a bug.
	UnknownStrategy Strategy = 0 // Unknown
	// OneForOne restarts only the child that ended.
	OneForOne Strategy = 1 // OneForOne
	// OneForAll stops all other children and then restarts all of them.
	OneForAll Strategy = 2 // OneForAll
	// RestForOne does the same for the child that ended and those that were started after it.
	RestForOne Strategy = 3 // RestForOne
)

//go:generate go tool github.com/gostdlib/base/values/generators/stringer -type=Restart -linecomment

// Restart says when a child's exit triggers its own restart. A group restart can also restart a running sibling.
type Restart uint8

const (
	// UnknownRestart indicates a bug.
	UnknownRestart Restart = 0 // Unknown
	// Always restarts the child however it ended.
	Always Restart = 1 // Always
	// OnFailure restarts the child unless its function returned nil on its own (goproc.ExitNormal). One that was stopped,
	// such as with Pid.Stop(), is restarted, whatever its function returned.
	OnFailure Restart = 2 // OnFailure
	// Never does not restart the child because of its own exit. A group strategy can still stop and replace it, also if
	// its function panics as it is stopped. If its OS process dies instead, as with os.Exit() or because it was frozen
	// and had to be killed, that cannot be told from it having ended on its own just before, so it is not replaced.
	Never Restart = 3 // Never
)

// options hold Start options.
type options struct {
	// Strategy says which children to restart when one of them ends. Default is OneForOne.
	Strategy Strategy
	// MaxRestarts is how many restarts there can be within Period. Default is 3.
	MaxRestarts int
	// Period is the time in which MaxRestarts applies. Default is 5 seconds.
	Period time.Duration
	// TreeTimeout is how long to wait for the descendants of a child that ended to end as well. Zero asks for
	// treeTimeout() to work it out from the Runtime.
	TreeTimeout time.Duration
}

func (o options) defaults() options {
	o.Strategy = OneForOne
	o.MaxRestarts = 3
	o.Period = 5 * time.Second
	return o
}

// Option configures Start. Options are applied in order, so later options override earlier ones. All options are
// optional: one that is left out keeps its default. What an option is given is used as is, see each.
type Option func(options) (options, error)

// WithStrategy sets which children to restart when one of them ends. Default is OneForOne.
func WithStrategy(s Strategy) Option {
	return func(o options) (options, error) {
		if s < OneForOne || s > RestForOne {
			return o, fmt.Errorf("WithStrategy(%s): not a valid strategy", s)
		}
		o.Strategy = s
		return o, nil
	}
}

// WithLimit sets how many restarts there can be within a period. With one more than that the supervisor gives up.
// Default is 3 in 5 seconds.
func WithLimit(restarts int, period time.Duration) Option {
	return func(o options) (options, error) {
		if restarts < 0 || period <= 0 {
			return o, fmt.Errorf("WithLimit(%d, %v): restarts cannot be negative and period must be more than 0", restarts, period)
		}
		o.MaxRestarts = restarts
		o.Period = period
		return o, nil
	}
}

// WithTreeTimeout sets how long to wait for the descendants of a child that ended, see goproc.WithOwner(), to end as well
// before it is restarted or the supervisor shuts down. If they do not, the supervisor stops with an error matching
// errors.TypeStopped, as a restarted child could find their names taken. Default is the longest that the Runtime can take
// to kill them, twice its CancelGrace and its StartTimeout (see goproc.WithOwner()), and at least 1 minute.
func WithTreeTimeout(d time.Duration) Option {
	return func(o options) (options, error) {
		if d <= 0 {
			return o, fmt.Errorf("WithTreeTimeout(%v): must be more than 0", d)
		}
		o.TreeTimeout = d
		return o, nil
	}
}

func resolveOptions(opts []Option) (options, error) {
	o := options{}.defaults()
	for _, opt := range opts {
		var err error
		o, err = opt(o)
		if err != nil {
			return o, err
		}
	}
	return o, nil
}

// childOptions hold NewChild options.
type childOptions struct {
	// Restart says when to restart the child. Default is Always.
	Restart Restart
	// Spawn are the options to spawn the child with. Default is none.
	Spawn []goproc.SpawnOption
}

func (o childOptions) defaults() childOptions {
	o.Restart = Always
	return o
}

// ChildOption configures NewChild. Options are applied in order, so later options override earlier ones. All options are
// optional: one that is left out keeps its default. What an option is given is used as is, see each.
type ChildOption func(childOptions) (childOptions, error)

// WithRestart sets when to restart the child. Default is Always.
func WithRestart(r Restart) ChildOption {
	return func(o childOptions) (childOptions, error) {
		if r < Always || r > Never {
			return o, fmt.Errorf("WithRestart(%s): not a valid value", r)
		}
		o.Restart = r
		return o, nil
	}
}

// WithSpawn adds options to spawn the child with. The name and the relation to the supervisor cannot be changed.
// Default is none.
func WithSpawn(opts ...goproc.SpawnOption) ChildOption {
	return func(o childOptions) (childOptions, error) {
		o.Spawn = append(o.Spawn, opts...)
		return o, nil
	}
}

func resolveChildOptions(opts []ChildOption) (childOptions, error) {
	o := childOptions{}.defaults()
	for _, opt := range opts {
		var err error
		o, err = opt(o)
		if err != nil {
			return o, err
		}
	}
	return o, nil
}

// treeTimeout returns how long to wait for the descendants of a child that ended: o.TreeTimeout if it was set, else
// the longest that the Runtime of ctx takes to kill them. A child has the grace to end, and then those it owns have it,
// and the start timeout, before they are killed.
func treeTimeout(ctx context.Context, o options) time.Duration {
	if o.TreeTimeout != 0 {
		return o.TreeTimeout
	}
	grace, start, ok := settings.Timeouts(ctx)
	if !ok {
		return time.Minute
	}
	return max(time.Minute, 2*grace+start)
}
