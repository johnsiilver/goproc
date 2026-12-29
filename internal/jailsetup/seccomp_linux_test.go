package jailsetup

import "testing"

// TestWorkerFilterAssembles checks that every jump of the seccomp filter goes forward to a label, as BPF requires.
func TestWorkerFilterAssembles(t *testing.T) {
	for _, network := range []bool{false, true} {
		for _, filesystem := range []bool{false, true} {
			if _, err := workerFilter(network, filesystem); err != nil {
				t.Errorf("workerFilter(%t, %t): got err == %v, want nil", network, filesystem, err)
			}
		}
	}
}
