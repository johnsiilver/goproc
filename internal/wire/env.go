package wire

import (
	"fmt"
	"os"
	"strconv"
)

const (
	envDir     = "GOPROC_DIR"
	envToken   = "GOPROC_TOKEN"
	envNode    = "GOPROC_NODE_ID"
	envJail    = "GOPROC_JAIL"
	envJailed  = "GOPROC_JAILED"
	envRuntime = "GOPROC_RUNTIME_ID"
	envPolicy  = "GOPROC_POLICY"
	envParent  = "GOPROC_PARENT_PID"
)

// Env is what a child process is told through its environment.
type Env struct {
	// Dir is the directory that holds the sockets.
	Dir string
	// Token proves the process belongs to this runtime.
	Token string
	// NodeID is the ID of the node.
	NodeID uint64
	// RuntimeID distinguishes this runtime from another one with overlapping node IDs.
	RuntimeID string
	// ParentPID lets a worker distinguish parent death from a broken session.
	ParentPID int
	// Jail is the bootstrap policy JSON. Nonempty means fd 3 is a connected Unix socket instead of using Dir.
	Jail string
	// Policy is the worker's named jail, if any.
	Policy string
	// Jailed is true if the worker has a policy that restricts it, which Jail can be without.
	Jailed bool
}

// Environ returns the environment variables that hold e.
func (e Env) Environ() []string {
	return []string{
		envDir + "=" + e.Dir,
		envToken + "=" + e.Token,
		envNode + "=" + strconv.FormatUint(e.NodeID, 10),
		envJail + "=" + e.Jail,
		envRuntime + "=" + e.RuntimeID,
		envPolicy + "=" + e.Policy,
		envParent + "=" + strconv.Itoa(e.ParentPID),
		envJailed + "=" + map[bool]string{true: "1", false: ""}[e.Jailed],
	}
}

// TakeEnv reads Env from the environment and removes it, so that programs this process starts do not mistake
// themselves for a node. ok is false if this process is not a child.
func TakeEnv() (e Env, ok bool, err error) {
	id, ok := os.LookupEnv(envNode)
	if !ok {
		return Env{}, false, nil
	}
	e = Env{
		Dir:       os.Getenv(envDir),
		Token:     os.Getenv(envToken),
		RuntimeID: os.Getenv(envRuntime),
		Policy:    os.Getenv(envPolicy),
		Jail:      os.Getenv(envJail),
		Jailed:    os.Getenv(envJailed) == "1",
	}
	parent := os.Getenv(envParent)
	if parent != "" {
		e.ParentPID, err = strconv.Atoi(parent)
		if err != nil {
			return Env{}, true, fmt.Errorf("%s is invalid: %w", envParent, err)
		}
	}
	for _, k := range []string{envDir, envToken, envNode, envJail, envJailed, envRuntime, envPolicy, envParent} {
		if err := os.Unsetenv(k); err != nil {
			return Env{}, true, err
		}
	}

	e.NodeID, err = strconv.ParseUint(id, 10, 64)
	if err != nil {
		return Env{}, true, fmt.Errorf("%s is invalid: %w", envNode, err)
	}
	if e.Jail == "" && (e.Dir == "" || e.Token == "") {
		return Env{}, true, fmt.Errorf("%s and %s must both be set", envDir, envToken)
	}
	if e.RuntimeID == "" {
		return Env{}, true, fmt.Errorf("%s must be set", envRuntime)
	}
	return e, true, nil
}
