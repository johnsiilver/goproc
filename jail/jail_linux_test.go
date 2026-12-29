package jail

import (
	"math"
	"testing"
	"time"
)

// TestSnapshotBoundsProcesses checks that a process limit that the kernel refuses for pids.max is refused by Snapshot:
// New() would otherwise accept a policy whose every worker fails to start.
func TestSnapshotBoundsProcesses(t *testing.T) {
	for _, test := range []struct {
		processes int64
		wantErr   bool
	}{
		{processes: 64},
		{processes: maxProcesses},
		{processes: maxProcesses + 1, wantErr: true},
		{processes: -1, wantErr: true},
	} {
		p := Policy{Linux: Linux{Resources: Resources{Parent: "/sys/fs/cgroup/x", Processes: test.processes}}}
		if _, err := p.Snapshot(); (err != nil) != test.wantErr {
			t.Errorf("Snapshot() with Processes %d: got err == %v, want error %t", test.processes, err, test.wantErr)
		}
	}
}

// TestSnapshotBoundsCPUQuota checks that a CPU quota that the kernel refuses for cpu.max is refused by Snapshot: New()
// would otherwise accept a policy whose every worker fails to start.
func TestSnapshotBoundsCPUQuota(t *testing.T) {
	for _, test := range []struct {
		quota   time.Duration
		wantErr bool
	}{
		{quota: 200 * time.Millisecond},
		{quota: maxCPUQuota},
		{quota: maxCPUQuota + time.Microsecond, wantErr: true},
		{quota: math.MaxInt64 / 1000 * 1000, wantErr: true},
	} {
		p := Policy{Linux: Linux{Resources: Resources{Parent: "/sys/fs/cgroup/x", CPUQuota: test.quota}}}
		if _, err := p.Snapshot(); (err != nil) != test.wantErr {
			t.Errorf("Snapshot() with CPUQuota %v: got err == %v, want error %t", test.quota, err, test.wantErr)
		}
	}
}
