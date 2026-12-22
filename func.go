package goproc

import (
	"fmt"
	"reflect"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/chans"
	"github.com/gostdlib/base/values/generics/promises"

	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/internal/call"
	"github.com/johnsiilver/goproc/internal/target"
	"github.com/johnsiilver/goproc/internal/wire"
)

// Go runs fn in another process, like "go fn(ctx, in)" does in another goroutine. The returned channel receives exactly
// one Response and is then closed. It does not have to be read.
//
// fn must be a top level function, because another process does not have the variables that a closure captured. I and
// O cannot contain channels, functions or unsafe.Pointers. They are copied, so changes fn makes to its input are not
// seen by the caller. If any of this is violated, Response.Err is of type errors.TypeBadArgs.
//
// ctx must have a Runtime attached, see Attach(). When ctx ends, so does the Context of the function. If the function
// does not return within the grace period after that, its process is killed. See WithCancelGrace().
//
// Response.Err is an errors.Error. If the function returned an error, errors.Is() works on it as it would have in the
// other process, for any error that has a Category and Type. See the errors package for the others.
func Go[I, O any](ctx context.Context, fn func(context.Context, I) (O, error), in I) <-chan promises.Response[O] {
	out := make(chan promises.Response[O], 1)
	c, err := newCall(ctx, fn)
	if err != nil {
		out <- promises.Response[O]{Err: err}
		close(out)
		return out
	}

	background(
		ctx,
		func() {
			defer close(out)
			out <- c.one(ctx, in)
		},
	)
	return out
}

// Stream runs fn in another process on every value received from in. All values are handled by the same process, one at
// a time and in order. The returned channel receives one Response for each. fn has the requirements of Go().
//
// An error returned by the function does not end the stream. If it panics, its process dies or ctx ends, then that is
// the last Response. The returned channel is closed after the last Response, or when in is closed. After that nothing
// is received from in anymore, so a sender should also watch ctx or the returned channel. The returned channel must be
// read until it is closed, unless ctx ends.
func Stream[I, O any](ctx context.Context, fn func(context.Context, I) (O, error), in <-chan I) <-chan promises.Response[O] {
	out := make(chan promises.Response[O], 1)
	c, err := newCall(ctx, fn)
	if err != nil {
		out <- promises.Response[O]{Err: err}
		close(out)
		return out
	}

	background(
		ctx,
		func() {
			defer close(out)
			c.stream(ctx, in, out)
		},
	)
	return out
}

// background runs fn in the background. It waits for another process, so it must not take up a slot in a Limited pool.
// It has to run even if ctx has ended, as the caller expects a result.
func background(ctx context.Context, fn func()) {
	context.Pool(ctx).Default().Submit(context.WithoutCancel(ctx), fn)
}

// fnCall is a call of a function in another process.
type fnCall[I, O any] struct {
	rt *Runtime
	fn target.Target
}

// newCall checks that fn can run in another process with the Runtime in ctx.
func newCall[I, O any](ctx context.Context, fn func(context.Context, I) (O, error)) (fnCall[I, O], error) {
	t, err := target.New(fn, reflect.TypeFor[I](), reflect.TypeFor[O]())
	if err != nil {
		return fnCall[I, O]{}, errBadArgs(ctx, err)
	}
	rt, err := runtimeOf(ctx)
	if err != nil {
		return fnCall[I, O]{}, err
	}
	return fnCall[I, O]{rt: rt, fn: t}, nil
}

func (c fnCall[I, O]) one(ctx context.Context, in I) promises.Response[O] {
	s, err := c.start(ctx)
	if err != nil {
		return promises.Response[O]{Err: err}
	}
	defer s.Close()

	r, _ := c.do(ctx, s, in)
	return r
}

func (c fnCall[I, O]) stream(ctx context.Context, in <-chan I, out chan<- promises.Response[O]) {
	s, err := c.start(ctx)
	if err != nil {
		last(ctx, out, promises.Response[O]{Err: err})
		return
	}
	defer s.Close()

	for {
		v, res := chans.Get(ctx, in)
		switch {
		case res.Closed():
			return
		case res.CanceledOrClosed():
			last(ctx, out, promises.Response[O]{Err: call.Canceled(ctx)})
			return
		}

		r, final := c.do(ctx, s, v)
		if final {
			last(ctx, out, r)
			return
		}
		if !chans.Put(ctx, out, r) {
			last(ctx, out, promises.Response[O]{Err: call.Canceled(ctx)})
			return
		}
	}
}

// last sends the last Response of a stream. Once ctx has ended nobody may be reading, so then it only sends if it can
// do so right away.
func last[O any](ctx context.Context, out chan<- promises.Response[O], r promises.Response[O]) {
	if !chans.Put(ctx, out, r) {
		chans.TryPut(out, r)
	}
}

func (c fnCall[I, O]) start(ctx context.Context) (*call.Session, error) {
	p := c.rt.peers
	return call.Start(ctx, call.Args{Leaser: p.Spawner, Router: p.Router, Func: c.fn, CancelGrace: p.CancelGrace, Nested: c.rt.nested})
}

// do runs the function on one value. If final is true, the session cannot be used anymore.
func (c fnCall[I, O]) do(ctx context.Context, s *call.Session, in I) (r promises.Response[O], final bool) {
	b, err := wire.Encode(c.rt.codec, in)
	if err != nil {
		return promises.Response[O]{Err: errCodec(ctx, c.fn.Name, "encode the input", err)}, false
	}
	result, final, err := s.Do(b.Bytes())
	b.Free()
	if err != nil {
		return promises.Response[O]{Err: err}, final
	}
	var out O
	err = c.rt.codec.Unmarshal(result.Payload, &out)
	result.Release()
	if err != nil {
		return promises.Response[O]{Err: errCodec(ctx, c.fn.Name, "decode the output", err)}, final
	}
	return promises.Response[O]{V: out}, final
}

func errCodec(ctx context.Context, name, what string, err error) error {
	return errors.E(ctx, errors.CatRequest, errors.TypeCodec, errors.Permanent(fmt.Errorf("function %s: could not %s: %w", name, what, err)))
}

func errBadArgs(ctx context.Context, err error) error {
	return errors.E(ctx, errors.CatRequest, errors.TypeBadArgs, errors.Permanent(err))
}
