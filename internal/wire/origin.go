package wire

import (
	"log/slog" // Only for slog.Attr, which is what our context package stores attributes as. Logging uses context.Log().
	"math"
	"time"

	"github.com/gostdlib/base/context"
	"go.opentelemetry.io/otel/propagation"
)

// Origin is what a Context says about the request it is for. It crosses to the process that works on the request, so
// that traces and logs from there can be related to it.
type Origin struct {
	// Trace is the OTEL trace context.
	Trace map[string]string
	// Attrs are the attributes to log with.
	Attrs []Attr
}

// NewOrigin returns the Origin of ctx.
func NewOrigin(ctx context.Context) Origin {
	o := Origin{Trace: map[string]string{}, Attrs: toAttrs(context.Attrs(ctx))}
	propagation.TraceContext{}.Inject(ctx, propagation.MapCarrier(o.Trace))
	return o
}

// Attach returns ctx with the Origin attached.
func (o Origin) Attach(ctx context.Context) context.Context {
	ctx = propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier(o.Trace))
	if len(o.Attrs) == 0 {
		return ctx
	}
	return context.AddAttrs(ctx, fromAttrs(o.Attrs)...)
}

// Attr is a slog.Attr that can be encoded.
type Attr struct {
	// Key is the key.
	Key string
	// Kind is the kind of the value. It says which of the other fields is set.
	Kind slog.Kind
	// Num is the value for a KindBool, KindInt64, KindUint64, KindFloat64 and KindDuration.
	Num uint64
	// Str is the value for a KindString.
	Str string
	// Time is the value for a KindTime.
	Time time.Time
	// Group is the value for a KindGroup.
	Group []Attr
}

func toAttrs(attrs []slog.Attr) []Attr {
	out := make([]Attr, 0, len(attrs))
	for _, a := range attrs {
		v := a.Value.Resolve()
		w := Attr{Key: a.Key, Kind: v.Kind()}
		switch v.Kind() {
		case slog.KindBool:
			if v.Bool() {
				w.Num = 1
			}
		case slog.KindInt64:
			w.Num = uint64(v.Int64())
		case slog.KindUint64:
			w.Num = v.Uint64()
		case slog.KindFloat64:
			w.Num = math.Float64bits(v.Float64())
		case slog.KindDuration:
			w.Num = uint64(v.Duration())
		case slog.KindTime:
			w.Time = v.Time()
		case slog.KindGroup:
			w.Group = toAttrs(v.Group())
		default: // Any other type may not exist in encoded form, so it becomes the text that would be logged.
			w.Kind = slog.KindString
			w.Str = v.String()
		}
		out = append(out, w)
	}
	return out
}

func fromAttrs(attrs []Attr) []slog.Attr {
	out := make([]slog.Attr, 0, len(attrs))
	for _, w := range attrs {
		a := slog.Attr{Key: w.Key}
		switch w.Kind {
		case slog.KindBool:
			a.Value = slog.BoolValue(w.Num == 1)
		case slog.KindInt64:
			a.Value = slog.Int64Value(int64(w.Num))
		case slog.KindUint64:
			a.Value = slog.Uint64Value(w.Num)
		case slog.KindFloat64:
			a.Value = slog.Float64Value(math.Float64frombits(w.Num))
		case slog.KindDuration:
			a.Value = slog.DurationValue(time.Duration(w.Num))
		case slog.KindTime:
			a.Value = slog.TimeValue(w.Time)
		case slog.KindGroup:
			a.Value = slog.GroupValue(fromAttrs(w.Group)...)
		default:
			a.Value = slog.StringValue(w.Str)
		}
		out = append(out, a)
	}
	return out
}
