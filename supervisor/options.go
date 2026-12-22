package supervisor

import (
	"fmt"
	"time"

	"github.com/johnsiilver/goproc"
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

// Restart says when to restart a child.
type Restart uint8

const (
	// UnknownRestart indicates a bug.
	UnknownRestart Restart = 0 // Unknown
	// Always restarts the child however it ended.
	Always Restart = 1 // Always
	// OnFailure restarts the child unless its function returned nil.
	OnFailure Restart = 2 // OnFailure
	// Never does not restart the child.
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
}

func (o options) defaults() options {
	o.Strategy = OneForOne
	o.MaxRestarts = 3
	o.Period = 5 * time.Second
	return o
}

// Option configures Start. Options are applied in order, so later options override earlier ones. All options are
// optional; zero values ask for defaults.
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
// optional; zero values ask for defaults.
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
