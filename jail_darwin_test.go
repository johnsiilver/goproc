package goproc

import (
	"testing"

	"github.com/gostdlib/base/context"

	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/jail"
)

func TestJailUnsupportedHostFailsNew(t *testing.T) {
	ctx := context.Attach(t.Context())
	policy := jail.Policy{Linux: jail.Linux{Filesystem: []jail.PathRule{}}}
	r, err := New(ctx, WithJails("", map[string]jail.Policy{"locked": policy}))
	if err == nil {
		r.Close(ctx)
		t.Fatal("New(): got err == nil, want an error for a jail that macOS cannot run")
	}
	if !errors.IsType(err, errors.TypeBadArgs) || !errors.Is(err, errors.ErrPermanent) {
		t.Fatalf("New(): got err == %v, want a permanent errors.TypeBadArgs", err)
	}
}
