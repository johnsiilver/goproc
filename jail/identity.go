package jail

import (
	"fmt"
	"os/user"
	"strconv"
)

func (i Identity) resolve() (Identity, error) {
	switch {
	case i.User != "" && i.UID != 0:
		return Identity{}, fmt.Errorf("jail identity cannot specify both User and UID")
	case i.Group != "" && i.GID != 0:
		return Identity{}, fmt.Errorf("jail identity cannot specify both Group and GID")
	}
	ids := Identity{UID: i.UID, GID: i.GID}
	if i.User != "" {
		u, err := user.Lookup(i.User)
		if err != nil {
			return Identity{}, fmt.Errorf("look up jail user %q: %w", i.User, err)
		}
		uid, err := strconv.ParseUint(u.Uid, 10, 32)
		if err != nil {
			return Identity{}, fmt.Errorf("invalid UID for jail user %q: %w", i.User, err)
		}
		ids.UID = uint32(uid)
		if i.Group == "" && i.GID == 0 {
			gid, err := strconv.ParseUint(u.Gid, 10, 32)
			if err != nil {
				return Identity{}, fmt.Errorf("invalid primary GID for jail user %q: %w", i.User, err)
			}
			ids.GID = uint32(gid)
		}
	}
	if i.Group != "" {
		g, err := user.LookupGroup(i.Group)
		if err != nil {
			return Identity{}, fmt.Errorf("look up jail group %q: %w", i.Group, err)
		}
		gid, err := strconv.ParseUint(g.Gid, 10, 32)
		if err != nil {
			return Identity{}, fmt.Errorf("invalid GID for jail group %q: %w", i.Group, err)
		}
		ids.GID = uint32(gid)
	}
	if ids.UID == 0 || ids.GID == 0 || ids.UID == ^uint32(0) || ids.GID == ^uint32(0) {
		return Identity{}, fmt.Errorf("jail identity requires a valid non-root UID and GID")
	}
	return ids, nil
}
