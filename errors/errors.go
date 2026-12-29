// Package errors defines the Category/Type taxonomy for goproc and the E() constructor that stamps every error with
// them. It is a drop-in superset of the standard library's errors package.
package errors

import (
	"fmt"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/errors"
)

//go:generate go tool github.com/gostdlib/base/values/generators/stringer -type=Category -linecomment

// Category is the broad class of an error.
type Category uint16

// Category implements the base errors.Category interface.
func (c Category) Category() string {
	return c.String()
}

const (
	// UnknownCategory indicates a bug, the error was not classified.
	UnknownCategory Category = 0 // Unknown
	// CatRequest is a problem with how goproc was called.
	CatRequest Category = 1 // Request
	// CatProcess is a problem with a child process: it would not start or it died.
	CatProcess Category = 2 // Process
	// CatRemote is a failure of the user's function inside the child process.
	CatRemote Category = 3 // Remote
)

//go:generate go tool github.com/gostdlib/base/values/generators/stringer -type=Type -linecomment

// Type is a subcategory within a Category.
type Type uint16

// Type implements the base errors.Type interface.
func (t Type) Type() string {
	return t.String()
}

const (
	// UnknownType indicates a bug, the error was not classified.
	UnknownType Type = 0 // Unknown

	// TypeBadArgs is an invalid argument or option.
	TypeBadArgs Type = 1 // BadArgs
	// TypeNoMain means New() was called in a program that did not call Main() first.
	TypeNoMain Type = 2 // NoMain
	// TypeNoRuntime means the Context passed to Go(), Spawn() or another function of goproc has no Runtime attached.
	TypeNoRuntime Type = 3 // NoRuntime
	// TypeCodec means a value could not be encoded or decoded.
	TypeCodec Type = 4 // Codec
	// TypeCanceled means the caller's Context ended before the function returned.
	TypeCanceled Type = 5 // Canceled

	// TypeSpawn means a child process could not be started.
	TypeSpawn Type = 100 // Spawn
	// TypeExecutableMismatch means a child process does not run the same executable as its parent, or that a function
	// was not found in it.
	TypeExecutableMismatch Type = 101 // ExecutableMismatch
	// TypeNodeDown means the child process died, or became unreachable, before the function returned.
	TypeNodeDown Type = 102 // NodeDown
	// TypeClosed means the Runtime is closed.
	TypeClosed Type = 103 // Closed
	// TypeNoProc means that the process a Pid or name refers to does not exist (anymore).
	TypeNoProc Type = 104 // NoProc
	// TypeNoReply means that a process ended without replying to a request, or that nobody waits for a reply anymore.
	TypeNoReply Type = 105 // NoReply
	// TypeNameTaken means that another process is registered under the name.
	TypeNameTaken Type = 106 // NameTaken
	// TypeLink means that a process was stopped because one it is linked to, or that owns it, ended.
	TypeLink Type = 107 // Link
	// TypeStopped means that a process was stopped with Pid.Stop().
	TypeStopped Type = 108 // Stopped
	// TypeRestartLimit means that a supervisor gave up because its children kept failing.
	TypeRestartLimit Type = 109 // RestartLimit
	// TypeMonitor means the actor's termination could not be confirmed.
	TypeMonitor Type = 110 // Monitor

	// TypeFunc means the user's function returned an error that has no Category/Type of its own.
	TypeFunc Type = 200 // Func
	// TypePanic means the user's function panicked or called runtime.Goexit().
	TypePanic Type = 201 // Panic
)

// Error is our base error type.
type Error = errors.Error

// EOption is an optional argument for E().
type EOption = errors.EOption

// ErrPermanent indicates an error is permanent and cannot be retried. It should not be used directly, but wrapped in
// another error. You can determine if an error is permanent with Is(err, ErrPermanent).
var ErrPermanent = errors.ErrPermanent

// E creates an Error with the given Category and Type. If msg is already an Error it is returned unchanged.
func E(ctx context.Context, c Category, t Type, msg error, options ...EOption) Error {
	// 2 skips this wrapper so that the recorded file and line are those of our caller.
	return errors.E(ctx, c, t, msg, append([]EOption{errors.WithCallNum(2)}, options...)...)
}

// Permanent wraps err so that retries stop on it.
func Permanent(err error) error {
	return fmt.Errorf("%w: %w", err, ErrPermanent)
}
