package jailsetup

import (
	"testing"

	"golang.org/x/sys/unix"
)

// TestRulesetScopesSignalsOnlyWithTSYNC checks that signals are scoped only when one Landlock domain restricts every
// thread at once. Before TSYNC, each thread is restricted on its own and gets a domain of its own, so a thread could not
// signal what another started, such as when os/exec kills a command whose Context ended, which would then never end.
func TestRulesetScopesSignalsOnlyWithTSYNC(t *testing.T) {
	for _, test := range []struct {
		abi  uintptr
		want uint64
	}{
		{abi: 6, want: 0},
		{abi: 7, want: 0},
		{abi: tsyncABI, want: unix.LANDLOCK_SCOPE_SIGNAL},
		{abi: tsyncABI + 1, want: unix.LANDLOCK_SCOPE_SIGNAL},
	} {
		if got := rulesetAttr(test.abi, false).Scoped; got != test.want {
			t.Errorf("rulesetAttr(ABI %d).Scoped = %#x, want %#x", test.abi, got, test.want)
		}
	}
	if rulesetAttr(9, true).Handled_access_fs&unix.LANDLOCK_ACCESS_FS_RESOLVE_UNIX == 0 {
		t.Error("rulesetAttr(restrictUnix) does not handle resolving Unix sockets")
	}
}
