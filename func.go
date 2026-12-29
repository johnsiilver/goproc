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
// O cannot contain channels, functions or unsafe.Pointers. Go() encodes its input before returning, so the caller may
// reuse or mutate it afterwards. Changes fn makes to its input are not seen by the caller. If these requirements are
// violated, Response.Err is of type errors.TypeBadArgs. Each encoded
// message payload is limited to 64 MiB.
//
// ctx must have a Runtime attached, see Attach(). When ctx ends, so does the Context of the function. If the function
// does not return within the grace period after that, its process is killed. See WithCancelGrace().
//
// Response.Err is an errors.Error. If the function returned an error, errors.Is() works on it as it would have in the
// other process, for any error that has a Category and Type. See the errors package for the others.
func Go[I, O any](ctx context.Context, fn func(context.Context, I) (O, error), in I, opts ...CallOption) <-chan promises.Response[O] {
	out := make(chan promises.Response[O], 1)
	c, err := newCall(ctx, fn, opts)
	if err != nil {
		out <- promises.Response[O]{Err: err}
		close(out)
		return out
	}
	if ctx.Err() != nil {
		out <- promises.Response[O]{Err: call.Canceled(ctx)}
		close(out)
		return out
	}
	b, err := wire.Encode(c.rt.codec, in)
	if err != nil {
		out <- promises.Response[O]{Err: errCodec(ctx, c.fn.Name, "encode the input", err)}
		close(out)
		return out
	}

	background(
		ctx,
		func() {
			defer close(out)
			defer func() { b.Free() }()
			out <- c.one(ctx, &b)
		},
	)
	return out
}

// Stream runs fn in another process on every value received from in, which must not be nil. All values are handled by
// the same process, one at a time and in order. The returned channel receives one Response for each. fn has the
// requirements of Go(). Encoded message payloads are limited to 64 MiB.
//
// An error returned by the function, or for an input that cannot be encoded, such as one over the limit, does not end
// the stream. If the function panics, its process dies or ctx ends, then that is the last Response; once ctx ended, it replaces a Response that was not read yet, if there is no room for both. The returned channel is closed after the last Response, or when in is closed. After that nothing
// is received from in anymore, so a sender should also watch ctx or the returned channel. The returned channel must be
// read until it is closed, unless ctx ends.
func Stream[I, O any](ctx context.Context, fn func(context.Context, I) (O, error), in <-chan I, opts ...CallOption) <-chan promises.Response[O] {
	out := make(chan promises.Response[O], 1)
	c, err := newCall(ctx, fn, opts)
	if err == nil && in == nil {
		err = errBadArgs(ctx, fmt.Errorf("Stream() input channel cannot be nil"))
	}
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
	rt   *Runtime
	fn   target.Target
	jail string
}

// newCall checks that fn can run in another process with the Runtime in ctx.
func newCall[I, O any](ctx context.Context, fn func(context.Context, I) (O, error), opts []CallOption) (fnCall[I, O], error) {
	t, err := target.New(fn, reflect.TypeFor[I](), reflect.TypeFor[O]())
	if err != nil {
		return fnCall[I, O]{}, errBadArgs(ctx, err)
	}
	rt, err := runtimeOf(ctx)
	if err != nil {
		return fnCall[I, O]{}, err
	}
	c := fnCall[I, O]{rt: rt, fn: t}
	if len(opts) > 0 {
		c.jail = opts[len(opts)-1].jail
	}
	return c, nil
}

func (c fnCall[I, O]) one(ctx context.Context, in *wire.Buf) promises.Response[O] {
	if ctx.Err() != nil {
		return promises.Response[O]{Err: call.Canceled(ctx)}
	}
	s, err := c.start(ctx, false)
	if err != nil {
		return promises.Response[O]{Err: err}
	}
	defer s.Close()

	r, _ := c.do(ctx, s, in)
	return r
}

func (c fnCall[I, O]) stream(ctx context.Context, in <-chan I, out chan promises.Response[O]) {
	var s *call.Session
	defer func() {
		if s != nil {
			s.Close()
		}
	}()
	for {
		v, res := chans.Get(ctx, in)
		switch {
		case res.Closed() && ctx.Err() == nil:
			return
		case res.CanceledOrClosed():
			last(ctx, out, promises.Response[O]{Err: call.Canceled(ctx)})
			return
		}

		b, err := wire.Encode(c.rt.codec, v)
		var r promises.Response[O]
		var final bool
		if err != nil {
			r.Err = errCodec(ctx, c.fn.Name, "encode the input", err)
		} else {
			if s == nil {
				s, err = c.start(ctx, true)
			}
			if err == nil {
				r, final = c.do(ctx, s, &b)
			} else {
				r.Err, final = err, true
			}
			b.Free()
		}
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
// do so right away, in place of a Response that waits to be read: a stream that ends with no error would look as if
// every input was handled.
func last[O any](ctx context.Context, out chan promises.Response[O], r promises.Response[O]) {
	if chans.Put(ctx, out, r) || chans.TryPut(out, r) {
		return
	}
	select {
	case <-out:
	default:
	}
	chans.TryPut(out, r)
}

func (c fnCall[I, O]) start(ctx context.Context, stream bool) (*call.Session, error) {
	p := c.rt.peers
	return call.Start(ctx, call.Args{Leaser: p.Spawner, Router: p.Router, Func: c.fn, CancelGrace: p.CancelGrace, Nested: c.rt.nested, Stream: stream, Jail: c.jail})
}

// do runs the function on one value. If final is true, the session cannot be used anymore.
func (c fnCall[I, O]) do(ctx context.Context, s *call.Session, in *wire.Buf) (r promises.Response[O], final bool) {
	result, final, err := s.Do(in)
	if err != nil {
		return promises.Response[O]{Err: err}, final
	}
	var out O
	if err = wire.Decode(c.rt.codec, result, &out); err != nil {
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
