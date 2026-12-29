//go:build linux && cgo

package jailsetup

/*
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/prctl.h>
#include <sys/syscall.h>
#include <linux/capability.h>

#ifndef PR_CAP_AMBIENT
#define PR_CAP_AMBIENT 47
#endif
#ifndef PR_CAP_AMBIENT_CLEAR_ALL
#define PR_CAP_AMBIENT_CLEAR_ALL 4
#endif
#ifndef PR_SET_SECUREBITS
#define PR_SET_SECUREBITS 28
#endif

// goproc_root_securebits must match rootSecurebits in setup_linux.go.
#define goproc_root_securebits ((1 << 0) | (1 << 1) | (1 << 2) | (1 << 3) | (1 << 5) | (1 << 6) | (1 << 7))

// goproc_drop_capabilities runs before the Go runtime starts any thread, so every thread inherits what it leaves. In a
// worker with a jail policy it clears every capability, as Apply does, after it locks off those of root if it is root. A
// failure is caught by Apply, which checks every thread. GOPROC_JAILED must match envJailed in internal/wire.
__attribute__((constructor)) static void goproc_drop_capabilities(void) {
	const char *jailed = getenv("GOPROC_JAILED");
	if (jailed == NULL || strcmp(jailed, "1") != 0) {
		return;
	}
	if (geteuid() == 0) {
		prctl(PR_SET_SECUREBITS, goproc_root_securebits, 0, 0, 0);
	}
	prctl(PR_CAP_AMBIENT, PR_CAP_AMBIENT_CLEAR_ALL, 0, 0, 0);
	struct __user_cap_header_struct header = {_LINUX_CAPABILITY_VERSION_3, 0};
	struct __user_cap_data_struct data[2] = {{0, 0, 0}, {0, 0, 0}};
	syscall(SYS_capset, &header, data);
}
*/
import "C"
