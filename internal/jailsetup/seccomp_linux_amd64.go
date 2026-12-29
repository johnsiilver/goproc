package jailsetup

import "golang.org/x/sys/unix"

// legacyMetadataCalls are the metadataCalls that only some architectures have.
var legacyMetadataCalls = []uint32{
	unix.SYS_CHMOD,
	unix.SYS_CHOWN,
	unix.SYS_LCHOWN,
	unix.SYS_UTIME,
	unix.SYS_UTIMES,
	unix.SYS_FUTIMESAT,
}
