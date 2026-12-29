package wire

import (
	"fmt"

	"github.com/gostdlib/base/context"

	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/internal/target"
)

//go:generate go tool github.com/gostdlib/base/values/generators/stringer -type=ExitKind -linecomment

// ExitKind is how an actor ended.
type ExitKind uint8

const (
	// UnknownExit indicates a bug.
	UnknownExit ExitKind = 0 // Unknown
	// ExitNormal means the function returned nil.
	ExitNormal ExitKind = 1 // Normal
	// ExitError means the function returned an error.
	ExitError ExitKind = 2 // Error
	// ExitPanic means the function panicked.
	ExitPanic ExitKind = 3 // Panic
	// ExitStopped means the function returned or panicked after being asked to.
	ExitStopped ExitKind = 4 // Stopped
	// ExitKilled means the function did not return after being asked to, so its OS process was killed.
	ExitKilled ExitKind = 5 // Killed
	// ExitAbandoned means the function did not return after being asked to, but could not be killed.
	ExitAbandoned ExitKind = 6 // Abandoned
	// ExitNodeDown means the OS process died.
	ExitNodeDown ExitKind = 7 // NodeDown
	// ExitNoProc means the actor was already gone.
	ExitNoProc ExitKind = 8 // NoProc
	// ExitMonitorFailed means that the watch ended without confirming that the actor ended.
	ExitMonitorFailed ExitKind = 9 // MonitorFailed
)

//go:generate go tool github.com/gostdlib/base/values/generators/stringer -type=Relation -linecomment

// Relation is how an actor depends on another.
type Relation uint8

const (
	// UnknownRelation means there is none.
	UnknownRelation Relation = 0 // None
	// RelationLink stops the actor if the other ends in any way but ExitNormal.
	RelationLink Relation = 1 // Link
	// RelationOwner stops the actor if the other ends.
	RelationOwner Relation = 2 // Owner
)

// Addr identifies an actor.
type Addr struct {
	// Runtime distinguishes addresses whose node and actor IDs overlap in other runtimes.
	Runtime string
	// Func is the name of the function the actor runs.
	Func string
	// Msg is the type of the messages the actor receives. A name alone does not tell types apart, as two types can have
	// the same one.
	Msg target.Type
	// Node is the ID of the node the actor is on.
	Node uint64
	// ID is the ID of the actor. It is unique on its node.
	ID uint64
}

// String implements fmt.Stringer.
func (a Addr) String() string {
	return fmt.Sprintf("%s<%d.%d>", a.Func, a.Node, a.ID)
}

// Ack reports if a request succeeded.
type Ack struct {
	// Failed is true if it did not.
	Failed bool
	// Err is the error. Only valid if Failed is true.
	Err errors.Remote
}

// NewAck returns the Ack for err, which can be nil.
func NewAck(err error) Ack {
	if err == nil {
		return Ack{}
	}
	return Ack{Failed: true, Err: errors.ToRemote(err)}
}

// Error returns the error in the Ack, or nil.
func (a Ack) Error(ctx context.Context) error {
	if !a.Failed {
		return nil
	}
	return errors.FromRemote(ctx, a.Err)
}

// Registration tells the spawner about an actor.
type Registration struct {
	// Pending is sent by the target worker before it returns Started to the caller.
	Pending bool
	// Addr identifies the actor.
	Addr Addr
	// Name is the name that it can be looked up with. Empty if it has none.
	Name string
	// Owner is set only for a supervised lifetime (WithOwner).
	Owner Addr
	// Lease is the lease of the process that the actor was started with, which the registration must name as well.
	Lease uint64
}

// Lookup asks for the actor with a name.
type Lookup struct {
	// Name is the name.
	Name string
	// Jail selects the policy of the name. Empty means the caller's policy.
	Jail string
}

// Found answers Lookup.
type Found struct {
	// Addr identifies the actor. Only valid if OK is true.
	Addr Addr
	// OK is true if there is one.
	OK bool
	// Ack reports a rejected lookup.
	Ack Ack
}

// Start starts an actor.
type Start struct {
	// Func is the function to run.
	Func target.Target
	// Arg is the encoded argument of the function.
	Arg []byte
	// Mailbox is the capacity of the mailbox.
	Mailbox int
	// Monitor is true if Exit must be sent when the actor ends.
	Monitor bool
	// Peer is the actor that this one depends on. Only valid if Relation is set.
	Peer Addr
	// Relation is how this actor depends on Peer.
	Relation Relation
	// Origin describes the request that the caller is working on.
	Origin Origin
	// Lease is the lease of the process that the caller holds. Only the holder of it can register the actor.
	Lease uint64

	received
}

// Started answers Start.
type Started struct {
	// Addr identifies the actor. Only valid if Ack is not Failed.
	Addr Addr
	// Ack reports if the actor was started.
	Ack Ack
}

// Message is a message for an actor.
type Message struct {
	// ID is the ID of the actor.
	ID uint64
	// Msg is the type of the message. It must be what the actor receives.
	Msg target.Type
	// Payload is the encoded message.
	Payload []byte
	// ReplyID identifies the reply. 0 if none is expected.
	ReplyID uint64

	received
}

// Answer passes a reply to the node that the question was sent to.
type Answer struct {
	// ReplyID is what was in the Message.
	ReplyID uint64
	// Payload is the encoded reply.
	Payload []byte

	received
}

// Reply passes a reply to the process that asked.
type Reply struct {
	// Payload is the encoded reply.
	Payload []byte

	received
}

// Target selects an actor to monitor.
type Target struct {
	// ID is the ID of the actor.
	ID uint64
	// Stop is true if the actor must be asked to end.
	Stop bool
}

// LinkTo makes an actor depend on another.
type LinkTo struct {
	// ID is the ID of the actor.
	ID uint64
	// Peer is the actor it will depend on.
	Peer Addr
}

// Exit reports that an actor ended.
type Exit struct {
	// Kind is how it ended.
	Kind ExitKind
	// Failed is true if there is an error.
	Failed bool
	// Err is the error. Only valid if Failed is true.
	Err errors.Remote
	// NodeEnds is true if the OS process ends along with the actor.
	NodeEnds bool
}
