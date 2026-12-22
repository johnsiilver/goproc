package wire

import (
	"fmt"
	"os"
	"strconv"
)

const (
	envDir   = "GOPROC_DIR"
	envToken = "GOPROC_TOKEN"
	envNode  = "GOPROC_NODE_ID"
)

// Env is what a child process is told through its environment.
type Env struct {
	// Dir is the directory that holds the sockets.
	Dir string
	// Token proves the process belongs to this runtime.
	Token string
	// NodeID is the ID of the node.
	NodeID uint64
}

// Environ returns the environment variables that hold e.
func (e Env) Environ() []string {
	return []string{envDir + "=" + e.Dir, envToken + "=" + e.Token, envNode + "=" + strconv.FormatUint(e.NodeID, 10)}
}

// TakeEnv reads Env from the environment and removes it, so that programs this process starts do not mistake
// themselves for a node. ok is false if this process is not a child.
func TakeEnv() (e Env, ok bool, err error) {
	id, ok := os.LookupEnv(envNode)
	if !ok {
		return Env{}, false, nil
	}
	e = Env{Dir: os.Getenv(envDir), Token: os.Getenv(envToken)}
	for _, k := range []string{envDir, envToken, envNode} {
		if err := os.Unsetenv(k); err != nil {
			return Env{}, true, err
		}
	}

	e.NodeID, err = strconv.ParseUint(id, 10, 64)
	if err != nil {
		return Env{}, true, fmt.Errorf("%s is invalid: %w", envNode, err)
	}
	if e.Dir == "" || e.Token == "" {
		return Env{}, true, fmt.Errorf("%s and %s must both be set", envDir, envToken)
	}
	return e, true, nil
}
