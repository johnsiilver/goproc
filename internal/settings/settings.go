// Package settings lets packages of this module read settings of the goproc.Runtime attached to a Context.
package settings

import (
	"time"

	"github.com/gostdlib/base/context"
)

// Timeouts returns the CancelGrace and StartTimeout of the Runtime attached to ctx, and false if there is none. The
// goproc package sets it.
var Timeouts = func(context.Context) (grace, start time.Duration, ok bool) { return 0, 0, false }
