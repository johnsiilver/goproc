package jail

import (
	"os/user"
	"strconv"
	"strings"
	"testing"
)

func TestResolveIdentityNames(t *testing.T) {
	u, err := user.Current()
	if err != nil {
		t.Skipf("no current account: %v", err)
	}
	uid, uidErr := strconv.ParseUint(u.Uid, 10, 32)
	gid, gidErr := strconv.ParseUint(u.Gid, 10, 32)
	if uidErr != nil || gidErr != nil || uid == 0 || gid == 0 {
		t.Skip("test needs a non-root account with numeric IDs")
	}
	want := Identity{UID: uint32(uid), GID: uint32(gid)}
	t.Run("primary group", func(t *testing.T) {
		got, err := (Identity{User: u.Username}).resolve()
		if got != want || err != nil {
			t.Fatalf("got (%+v, %v), want %+v", got, err, want)
		}
	})
	t.Run("explicit group name", func(t *testing.T) {
		g, err := user.LookupGroupId(u.Gid)
		if err != nil {
			t.Skipf("no group name for primary GID: %v", err)
		}
		got, err := (Identity{UID: want.UID, Group: g.Name}).resolve()
		if got != want || err != nil {
			t.Fatalf("got (%+v, %v), want %+v", got, err, want)
		}
	})
}

func TestResolveIdentityRejectsInvalidSelectors(t *testing.T) {
	for _, tt := range []struct {
		identity Identity
		want     string
	}{
		{Identity{User: "worker", UID: 123}, "both User and UID"},
		{Identity{UID: 123, Group: "workers", GID: 456}, "both Group and GID"},
		{Identity{User: "goproc-no-such-account-4a597286"}, "look up jail user"},
		{Identity{UID: 123, Group: "goproc-no-such-group-4a597286"}, "look up jail group"},
		{Identity{GID: 456}, "valid non-root UID and GID"},
	} {
		if _, err := tt.identity.resolve(); err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%+v: got %v, want %q", tt.identity, err, tt.want)
		}
	}
}
