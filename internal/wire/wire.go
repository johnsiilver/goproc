/*
Package wire defines the messages goproc processes send each other over Unix sockets.

Two processes talk over one session: a Unix connection that is multiplexed into streams. The process that dialed sends
a Preface on the connection and the other answers with an Admission before the session starts, so authentication
happens once per session. Every stream then starts with a Hello that has a Role. The Role determines which messages
follow and in which order, so no message needs an envelope saying what it is or which request it answers.

A child dials the spawner's socket when it starts, and that session lives as long as the child: its end tells the child
that its parent died, and tells the parent that the child is gone. All traffic between the two is on streams of it. A
node that needs another node dials that node's socket on first use and keeps the session.

Streams to the spawner, which only children open: the original process calls the spawner directly.

	lease     Hello, then Grant back. The lease is held for as long as the stream is open. The caller ends it with
	          Release, which is not answered unless its Outcome is OutcomeLost: then Released follows, with how the
	          process exited. The end of the stream without a Release means that the caller died, so the node is killed.
	watch     Hello, then Released back once the node is gone. Its Exit is empty if how it exited is not known.
	register  Hello, Registration, then Ack back. The caller of Spawn reports a new actor before it lets it run.
	ended     Hello, Addr, then Ack back. A node reports that an actor ended.
	lookup    Hello, Lookup, then Found back.

Streams to a node:

	session   Hello, Open, then any number of Item, each answered by a Result before the next is sent. The caller writes
	          Hello, Open and the first Item at once. EOF while the node is running the function cancels it. EOF
	          otherwise ends the session.
	start     Hello, Start, then Started back. An Ack from the caller then makes the function run, EOF calls it off. If the
	          caller asked to monitor the actor, Exit follows when that ends.
	deliver   Hello, then any number of Message, each answered by an Ack once it is in the mailbox and before the next is
	          sent. They can be for different actors. A Message with a ReplyID is the last one: after the Ack, Reply
	          follows. EOF instead of that means there will be no reply.
	monitor   Hello, Target, then Ack back. Exit follows when the actor ends. EOF instead of that means the node died.
	link      Hello, LinkTo, then Ack back.
	reply     Hello, Answer, then Ack back once it was passed on to the process that asked. Only used by a process that
	          does not hold the question: the node that does passes the reply on without a stream.
*/
package wire

import (
	"time"

	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/internal/target"
)

//go:generate go tool github.com/gostdlib/base/values/generators/stringer -type=Role -linecomment

// Role is the purpose of a stream, or of a session in a Preface.
type Role uint8

const (
	// UnknownRole indicates a bug.
	UnknownRole Role = 0 // Unknown

	// RoleNode is a new node starting its session with the spawner, which tells the spawner that it is ready. Only valid
	// in a Preface.
	RoleNode Role = 1 // Node
	// RoleLease asks the spawner for a node to use.
	RoleLease Role = 2 // Lease
	// RoleWatch asks the spawner to report when a node is gone.
	RoleWatch Role = 3 // Watch
	// RoleRegister tells the spawner about a new actor.
	RoleRegister Role = 4 // Register
	// RoleEnded tells the spawner that an actor ended.
	RoleEnded Role = 5 // Ended
	// RoleLookup asks the spawner for the actor with a name.
	RoleLookup Role = 6 // Lookup

	// RoleSession runs a function on a node.
	RoleSession Role = 20 // Session
	// RoleStart starts an actor on a node.
	RoleStart Role = 21 // Start
	// RoleDeliver puts a message in the mailbox of an actor.
	RoleDeliver Role = 22 // Deliver
	// RoleMonitor reports when an actor ends and can ask it to.
	RoleMonitor Role = 23 // Monitor
	// RoleLink makes an actor depend on another.
	RoleLink Role = 24 // Link
	// RoleReply answers a message.
	RoleReply Role = 25 // Reply
	// RolePeer is a node starting a session with another node. Only valid in a Preface.
	RolePeer Role = 26 // Peer
)

//go:generate go tool github.com/gostdlib/base/values/generators/stringer -type=Outcome -linecomment

// Outcome is how the use of a node ended.
type Outcome uint8

const (
	// UnknownOutcome indicates a bug.
	UnknownOutcome Outcome = 0 // Unknown
	// OutcomeDone means the session completed and the node is healthy.
	OutcomeDone Outcome = 1 // Done
	// OutcomeAbandoned means the node did not stop when asked and has to be killed.
	OutcomeAbandoned Outcome = 2 // Abandoned
	// OutcomeLost means the stream to the node broke, so it is most likely dead.
	OutcomeLost Outcome = 3 // Lost
	// OutcomeDetached means the node runs an actor and is to be left alone.
	OutcomeDetached Outcome = 4 // Detached
)

// Preface is the first message on a connection. It starts a session.
type Preface struct {
	// Token proves the sender belongs to this runtime.
	Token string
	// Role is RoleNode for a node that dials the spawner, and RolePeer for a node that dials another node.
	Role Role
	// NodeID is the ID of the node that sends it.
	NodeID uint64
	// Exe identifies the executable of the node that sends it.
	Exe string
}

// Admission answers a Preface. If the Ack is not Failed, the session starts.
type Admission struct {
	// Welcome is the configuration of a node. Only set when answering RoleNode.
	Welcome Welcome
	// Ack reports if the session was accepted.
	Ack Ack
}

// Hello is the first message on every stream.
type Hello struct {
	// Role says what kind of stream this is.
	Role Role
	// NodeID is the ID of the node to watch. Only set for RoleWatch.
	NodeID uint64
}

// Welcome is the configuration that the spawner gives a node when it accepts it.
type Welcome struct {
	// Shared is true if the node serves many sessions. Otherwise it serves one and exits.
	Shared bool
	// MaxConcurrent is how many functions a shared node runs at the same time. 0 is no limit.
	MaxConcurrent int
	// CancelGrace is how long a cancelled function has to return.
	CancelGrace time.Duration
	// StartTimeout is how long a process has to become ready.
	StartTimeout time.Duration
	// Codec is the type of the codec that everything is encoded with. Its zero value is the codec.
	Codec target.Type
}

// Grant answers a request for a lease.
type Grant struct {
	// Node is the ID of the node.
	Node uint64
	// Err is why there is no node. Only valid if Failed is true.
	Err errors.Remote
	// Failed is true if no node could be provided.
	Failed bool
}

// Release ends a lease.
type Release struct {
	// Outcome is how the use of the node ended.
	Outcome Outcome
}

// Released answers a Release with OutcomeLost, and a watch once the node is gone.
type Released struct {
	// Exit describes how the process of the node exited. It is empty if that is not known.
	Exit string
}

// Open starts a session.
type Open struct {
	// Func is the function to run.
	Func target.Target
	// Deadline is the deadline of the caller's Context. Zero if it has none.
	Deadline time.Time
	// Origin describes the request that the caller is working on.
	Origin Origin
	// Nested is true if the caller is itself a node.
	Nested bool
}

// Item is one input for the function.
type Item struct {
	// Payload is the encoded input.
	Payload []byte

	received
}

// Result is the outcome of running the function on one Item.
type Result struct {
	// Payload is the encoded output. Only valid if Failed is false.
	Payload []byte
	// Err is the error. Only valid if Failed is true.
	Err errors.Remote
	// Failed is true if there was an error.
	Failed bool
	// Final is true if the node ends the session after this.
	Final bool

	received
}

