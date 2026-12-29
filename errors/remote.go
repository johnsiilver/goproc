package errors

import (
	"reflect"
	"strings"
	"unicode/utf8"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/errors"
)

// boundedText leaves room in wire headers for other fields, including errors from custom taxonomies.
func boundedText(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	const marker = " [truncated]"
	end := maxBytes - len(marker)
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end] + marker
}

// Ident identifies a Category or Type value from any package in a form that can cross a process boundary.
type Ident struct {
	// Pkg is the import path of the package that declares the Go type.
	Pkg string
	// Name is the name of the Go type, after a "*" for each pointer to it that the value is.
	Name string
	// Value is what the Category() or Type() method returned.
	Value string
}

// Category implements the base errors.Category interface.
func (i Ident) Category() string {
	return i.Value
}

// Type implements the base errors.Type interface.
func (i Ident) Type() string {
	return i.Value
}

// identOf identifies the type of v. A pointer type has no name or package itself, so it is identified by the type it
// points to, with a "*" in front of the name for each pointer.
func identOf(v any, value string) Ident {
	t := reflect.TypeOf(v)
	stars := 0
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
		stars++
	}
	return Ident{Pkg: t.PkgPath(), Name: strings.Repeat("*", stars) + t.Name(), Value: value}
}

func catIdent(c errors.Category) Ident {
	switch v := c.(type) {
	case nil:
		return Ident{}
	case Ident:
		return v // Already crossed a process boundary.
	}
	return identOf(c, c.Category())
}

func typeIdent(t errors.Type) Ident {
	switch v := t.(type) {
	case nil:
		return Ident{}
	case Ident:
		return v // Already crossed a process boundary.
	}
	return identOf(t, t.Type())
}

// Remote is the form of an error that crosses a process boundary.
type Remote struct {
	// Msg is the text of the error.
	Msg string
	// Category and Type identify the error.
	Category, Type Ident
	// Permanent, Canceled and DeadlineExceeded record which well known sentinels the error wrapped.
	Permanent, Canceled, DeadlineExceeded bool
}

// ToRemote converts err so it can be sent to another process. If err does not have a Category and Type, it is given
// CatRemote and TypeFunc. Text longer than 8 KiB is truncated. err cannot be nil.
func ToRemote(err error) (r Remote) {
	defer func() {
		if recover() != nil {
			r = Remote{
				Msg:      "error value panicked while converting it for remote delivery",
				Category: catIdent(CatRemote),
				Type:     typeIdent(TypeFunc),
			}
		}
	}()
	r = Remote{
		Msg:              boundedText(err.Error(), 8<<10),
		Category:         catIdent(CatRemote),
		Type:             typeIdent(TypeFunc),
		Permanent:        Is(err, ErrPermanent),
		Canceled:         Is(err, context.Canceled),
		DeadlineExceeded: Is(err, context.DeadlineExceeded),
	}
	if e, ok := AsType[Error](err); ok && e.Category != nil {
		r.Category = catIdent(e.Category)
		r.Type = typeIdent(e.Type)
		// If a taxonomy cannot fit, use the generic remote classification rather than sending an incomplete identity.
		if !r.Category.fits() || !r.Type.fits() {
			r.Category, r.Type = catIdent(CatRemote), typeIdent(TypeFunc)
		}
	}
	return r
}

func (i Ident) fits() bool {
	return len(i.Pkg) <= 1024 && len(i.Name) <= 1024 && len(i.Value) <= 1024
}

// remoteMsg is the message of a rebuilt error. It unwraps to the sentinels the original error wrapped.
type remoteMsg struct {
	msg       string
	sentinels []error
}

// Error implements error.
func (r remoteMsg) Error() string {
	return r.msg
}

// Unwrap allows Is() to find the sentinels.
func (r remoteMsg) Unwrap() []error {
	return r.sentinels
}

// FromRemote rebuilds an error that was sent from another process. Is() matches it against any Error that has the same
// Category and Type as the original, including those from packages goproc knows nothing about. It also matches
// ErrPermanent, context.Canceled and context.DeadlineExceeded if the original did. Other identity, such as custom
// error types used with As(), does not survive the trip.
func FromRemote(ctx context.Context, r Remote) Error {
	msg := remoteMsg{msg: r.Msg}
	if r.Permanent {
		msg.sentinels = append(msg.sentinels, ErrPermanent)
	}
	if r.Canceled {
		msg.sentinels = append(msg.sentinels, context.Canceled)
	}
	if r.DeadlineExceeded {
		msg.sentinels = append(msg.sentinels, context.DeadlineExceeded)
	}

	e := errors.E(ctx, r.Category, r.Type, msg, errors.WithCallNum(2))
	e.IsFunc = func(target error) bool {
		t, ok := target.(Error)
		if !ok || t.Category == nil {
			return false
		}
		return catIdent(t.Category) == r.Category && typeIdent(t.Type) == r.Type
	}
	return e
}

// IsType reports if err is an Error of type t, no matter which process it comes from. It is cheaper than using Is()
// with a target made by E(), which also records the target in the current trace.
func IsType(err error, t Type) bool {
	e, ok := AsType[Error](err)
	return ok && e.Type != nil && typeIdent(e.Type) == typeIdent(t)
}
