package errors

import (
	"fmt"
	"testing"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/errors"
)

type otherCat uint8

func (otherCat) Category() string { return "Request" }

type otherType uint8

func (otherType) Type() string { return "BadArgs" }

func TestFromRemote(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	own := E(ctx, CatRequest, TypeBadArgs, New("a"))
	other := errors.E(ctx, otherCat(1), otherType(1), New("a"))

	// Go() documents that callers can use Is() to branch on these.
	tests := []struct {
		name   string
		err    error
		is     []error
		notIs  []error
		rounds int
	}{
		{name: "Success: our own taxonomy", err: own, is: []error{own}, notIs: []error{other, E(ctx, CatRequest, TypeCodec, nil), ErrPermanent}},
		{name: "Success: a foreign taxonomy with the same names is kept apart", err: other, is: []error{other}, notIs: []error{own}},
		{name: "Success: wrapped Error", err: fmt.Errorf("b: %w", own), is: []error{own}},
		{name: "Success: plain error", err: New("a"), is: []error{E(ctx, CatRemote, TypeFunc, nil)}, notIs: []error{own}},
		{name: "Success: permanent", err: Permanent(New("a")), is: []error{ErrPermanent}, notIs: []error{context.Canceled}},
		{name: "Success: canceled", err: context.Canceled, is: []error{context.Canceled}, notIs: []error{context.DeadlineExceeded}},
		{name: "Success: deadline exceeded", err: context.DeadlineExceeded, is: []error{context.DeadlineExceeded}, notIs: []error{context.Canceled}},
		{name: "Success: crosses several processes", err: Join(other, ErrPermanent), is: []error{other, ErrPermanent}, notIs: []error{own}, rounds: 2},
	}

	for _, test := range tests {
		got := test.err
		for i := 0; i <= test.rounds; i++ {
			got = FromRemote(ctx, ToRemote(got))
		}
		for _, target := range test.is {
			if !Is(got, target) {
				t.Errorf("TestFromRemote(%s): got Is(%v) == false, want true", test.name, target)
			}
		}
		for _, target := range test.notIs {
			if Is(got, target) {
				t.Errorf("TestFromRemote(%s): got Is(%v) == true, want false", test.name, target)
			}
		}
	}
}
