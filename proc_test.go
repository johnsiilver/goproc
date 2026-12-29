package goproc

import (
	"fmt"
	"log/slog" // Only for slog.Attr. See internal/wire/origin.go.
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/values/chans"
	"github.com/kylelemons/godebug/pretty"

	"github.com/johnsiilver/goproc/codec"
	"github.com/johnsiilver/goproc/errors"
	"github.com/johnsiilver/goproc/internal/target"
	"github.com/johnsiilver/goproc/internal/wire"
)

// command tells a worker what to do.
type command struct {
	Append  int                   // Remember this number.
	List    ReplyTo[[]int]        // Reply with the numbers.
	OSPid   ReplyTo[int]          // Reply with the PID of the OS process.
	Forward Pid[command]          // Send List on to this process instead of replying.
	Spawn   string                // Spawn a worker as "link", "owner" or "none". Or "Link" to call Pid.Link().
	Spawned ReplyTo[Pid[command]] // Reply with the Pid of that.
	End     string                // End the process: "return", "error", "panic", "exit".
	Self    ReplyTo[bool]         // Reply if Self() works for command, and fails for another message type.
}

func workerFn(ctx context.Context, arg string, mailbox <-chan command) error {
	if arg != "" {
		return end(arg)
	}
	var numbers []int
	for c := range chans.Iter(ctx, mailbox) {
		switch {
		case c.Append != 0:
			numbers = append(numbers, c.Append)
		case c.Forward != (Pid[command]{}):
			if err := c.Forward.Send(ctx, command{List: c.List}); err != nil {
				return err
			}
		case c.List.Valid():
			if err := c.List.Send(ctx, numbers); err != nil {
				return err
			}
			// ReplyTo.Send() promises this type for a reply that nobody waits for anymore.
			if err := c.List.Send(ctx, numbers); !errors.IsType(err, errors.TypeNoReply) {
				return fmt.Errorf("the second reply to a question: got err == %v, want errors.TypeNoReply", err)
			}
		case c.Self.Valid():
			pid, err := Self[command](ctx)
			_, otherErr := Self[int](ctx)
			if err := c.Self.Send(ctx, err == nil && pid.ID != 0 && otherErr != nil); err != nil {
				return err
			}
		case c.OSPid.Valid():
			if err := c.OSPid.Send(ctx, os.Getpid()); err != nil {
				return err
			}
		case c.Spawn != "":
			pid, err := spawnRelated(ctx, c.Spawn)
			if err != nil {
				return err
			}
			if err := c.Spawned.Send(ctx, pid); err != nil {
				return err
			}
		case c.End != "":
			return end(c.End)
		}
	}
	return ctx.Err()
}

func spawnRelated(ctx context.Context, how string) (Pid[command], error) {
	switch how {
	case "link":
		return Spawn(ctx, workerFn, "", WithLink())
	case "owner":
		return Spawn(ctx, workerFn, "", WithOwner())
	}
	pid, err := Spawn(ctx, workerFn, "")
	if err == nil && how == "Link" {
		err = pid.Link(ctx)
	}
	return pid, err
}

func end(how string) error {
	switch how {
	case "error":
		return fmt.Errorf("failed")
	case "long error":
		return fmt.Errorf("%s", strings.Repeat("diagnostic ", 8192))
	case "panic":
		panic("failed")
	case "exit":
		os.Exit(3)
	}
	return nil
}

func stubbornFn(ctx context.Context, _ struct{}, mailbox <-chan int) error { select {} }

func otherFn(ctx context.Context, _ struct{}, mailbox <-chan int) error {
	<-ctx.Done()
	return nil
}

func panicsWhenStoppedFn(ctx context.Context, _ struct{}, mailbox <-chan int) error {
	<-ctx.Done()
	panic("cleaning up after a stop")
}

func attemptsLinkFn(ctx context.Context, foreign Pid[command], mailbox <-chan ReplyTo[bool]) error {
	reply, res := chans.Get(ctx, mailbox)
	if !res.OK() {
		return ctx.Err()
	}
	return reply.Send(ctx, errors.IsType(foreign.Link(ctx), errors.TypeBadArgs))
}

type panickingActorError struct{}

func (*panickingActorError) Error() string { panic("Error() panicked") }

func panickingActorErrorFn(context.Context, struct{}, <-chan struct{}) error {
	var err *panickingActorError
	return err
}

func TestPanickingActorErrorDoesNotKillSharedWorker(t *testing.T) {
	t.Parallel()

	ctx, _ := newRuntime(t, WithShared(1))
	healthy, _, err := SpawnMonitor(ctx, workerFn, "")
	if err != nil {
		t.Fatal(err)
	}
	before := <-healthy.Ask(ctx, func(r ReplyTo[int]) command { return command{OSPid: r} })
	if before.Err != nil {
		t.Fatal(before.Err)
	}

	_, ended, err := SpawnMonitor(ctx, panickingActorErrorFn, struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	exit := <-ended
	if exit.Kind != ExitError {
		t.Fatalf("panicking error actor exit = %s, want Error", exit.Kind)
	}

	after := <-healthy.Ask(ctx, func(r ReplyTo[int]) command { return command{OSPid: r} })
	if after.Err != nil {
		t.Fatal(after.Err)
	}
	if after.V != before.V {
		t.Fatalf("shared worker changed from pid %d to %d after error conversion", before.V, after.V)
	}
}

func badArgFn(ctx context.Context, _ badGob, _ <-chan int) error {
	<-ctx.Done()
	return nil
}

// TestProcCodecPanic tests that an argument or message that panics when it is decoded fails with TypeCodec, and that the
// shared worker keeps running.
func TestProcCodecPanic(t *testing.T) {
	t.Parallel()

	ctx, _ := newRuntime(t, WithShared(1))
	before := <-Go(ctx, pidFn, struct{}{})
	if before.Err != nil {
		t.Fatal(before.Err)
	}
	if _, err := Spawn(ctx, badArgFn, badGob{}); !errors.IsType(err, errors.TypeCodec) {
		t.Errorf("TestProcCodecPanic: Spawn(): got err == %v, want TypeCodec", err)
	}
	pid, err := Spawn(ctx, sinkFn[badGob], struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	if err := pid.Send(ctx, badGob{}); !errors.IsType(err, errors.TypeCodec) {
		t.Errorf("TestProcCodecPanic: Send(): got err == %v, want TypeCodec", err)
	}
	if err := pid.Stop(ctx); err != nil {
		t.Errorf("TestProcCodecPanic: Stop(): got err == %v, want nil", err)
	}
	after := <-Go(ctx, pidFn, struct{}{})
	if after.Err != nil || after.V != before.V {
		t.Errorf("TestProcCodecPanic: shared worker: got (%d, %v), want (%d, nil)", after.V, after.Err, before.V)
	}
}

// spawnsFn spawns a worker and returns, which ends its own OS process.
func spawnsFn(ctx context.Context, _ struct{}) (Pid[command], error) { return Spawn(ctx, workerFn, "") }

func attrsFn(ctx context.Context, _ struct{}) ([]string, error) {
	var out []string
	for _, a := range context.Attrs(ctx) {
		out = append(out, fmt.Sprintf("%s %s", a.Value.Kind(), a))
	}
	return out, nil
}

func list(r ReplyTo[[]int]) command { return command{List: r} }

func osPid(r ReplyTo[int]) command { return command{OSPid: r} }

// mustSpawn spawns a worker.
func mustSpawn(t *testing.T, ctx context.Context, options ...SpawnOption) Pid[command] {
	t.Helper()
	pid, err := Spawn(ctx, workerFn, "", options...)
	if err != nil {
		t.Fatalf("%s: Spawn(): got err == %s, want err == nil", t.Name(), err)
	}
	return pid
}

// isRunning reports if a process responds.
func isRunning(ctx context.Context, pid Pid[command]) bool {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	return (<-pid.Ask(ctx, osPid)).Err == nil
}

func TestSharedMonitorReceivesLargeDiagnostic(t *testing.T) {
	ctx, _ := newRuntime(t, WithShared(1))
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	_, ended, err := SpawnMonitor(ctx, workerFn, "long error")
	if err != nil {
		t.Fatal(err)
	}
	if exit, ok := <-ended; !ok || exit.Kind != ExitError || !errors.IsType(exit.Err, errors.TypeFunc) ||
		!strings.Contains(exit.Err.Error(), "[truncated]") {
		t.Fatalf("monitor = (%v, %v), want ExitError with a bounded diagnostic", exit, ok)
	}
	if result := <-Go(ctx, doubleFn, 21); result.Err != nil || result.V != 42 {
		t.Fatalf("worker after exit: %+v", result)
	}
}

// modes are the ways in which a Runtime can run processes.
func modes(t *testing.T, options ...Option) map[string]context.Context {
	t.Helper()
	isolated, _ := newRuntime(t, options...)
	prewarmed, _ := newRuntime(t, append(options, WithPrewarm(2))...)
	shared, _ := newRuntime(t, append(options, WithShared(2))...)
	return map[string]context.Context{"isolated": isolated, "prewarmed": prewarmed, "shared": shared}
}

func TestSend(t *testing.T) {
	t.Parallel()

	for mode, ctx := range modes(t) {
		pid := mustSpawn(t, ctx, WithMailbox(3))
		var want []int
		for i := 1; i <= 50; i++ {
			if err := pid.Send(ctx, command{Append: i}); err != nil {
				t.Errorf("TestSend(%s): got err == %s, want err == nil", mode, err)
			}
			want = append(want, i)
		}
		r := <-pid.Ask(ctx, list)
		if r.Err != nil {
			t.Errorf("TestSend(%s): Ask(): got err == %s, want err == nil", mode, r.Err)
			continue
		}
		if diff := pretty.Compare(want, r.V); diff != "" {
			t.Errorf("TestSend(%s): -want/+got:\n%s", mode, diff)
		}

		if err := pid.Stop(ctx); err != nil {
			t.Errorf("TestSend(%s): Stop(): got err == %s, want err == nil", mode, err)
		}
		// Supervised code looks up a name again on this type.
		if err := pid.Send(ctx, command{Append: 1}); !errors.IsType(err, errors.TypeNoProc) {
			t.Errorf("TestSend(%s): to a process that ended: got err == %v, want TypeNoProc", mode, err)
		}
	}
}

// sinkFn receives messages of any type until it is stopped.
func sinkFn[M any](ctx context.Context, _ struct{}, mailbox <-chan M) error {
	<-ctx.Done()
	return nil
}

// spawnMsg spawns a process under name whose messages are of a type that is called msg inside this function only, and
// returns its Pid encoded.
func spawnMsg(ctx context.Context, name string) ([]byte, error) {
	type msg struct {
		N int
	}
	pid, err := Spawn(ctx, sinkFn[msg], struct{}{}, WithProcName(name))
	if err != nil {
		return nil, err
	}
	return (codec.Gob{}).Append(nil, pid)
}

// TestPidType tests that a Pid only sends messages of the type that the process receives, also after it was decoded as
// a Pid of another type.
func TestPidType(t *testing.T) {
	t.Parallel()

	// Another type called msg, which has other fields.
	type msg struct {
		S string
	}
	const msgName = "pidTypeMsg"

	// A Pid is checked by the process that sends and by the one that receives, which is a shared process or not.
	for mode, ctx := range modes(t) {
		pid := mustSpawn(t, ctx)
		b, err := (codec.Gob{}).Append(nil, pid)
		if err != nil {
			t.Fatalf("TestPidType(%s): got err == %s, want err == nil", mode, err)
		}
		var wrong Pid[int]
		if err := (codec.Gob{}).Unmarshal(b, &wrong); err != nil {
			t.Fatalf("TestPidType(%s): got err == %s, want err == nil", mode, err)
		}

		b, err = spawnMsg(ctx, msgName)
		if err != nil {
			t.Fatalf("TestPidType(%s): got err == %s, want err == nil", mode, err)
		}
		var same Pid[msg]
		if err := (codec.Gob{}).Unmarshal(b, &same); err != nil {
			t.Fatalf("TestPidType(%s): got err == %s, want err == nil", mode, err)
		}
		if got, want := same.Msg.Name, target.TypeFor[msg]().Name; got != want {
			t.Fatalf("TestPidType(%s): the two types are called %s and %s, want the same name", mode, got, want)
		}

		tests := []struct {
			name    string
			call    func(ctx context.Context) error
			wantErr bool
		}{
			{name: "Success: Send with the right type", call: func(ctx context.Context) error { return pid.Send(ctx, command{Append: 1}) }},
			{
				name: "Success: Self works for the right type only",
				call: func(ctx context.Context) error {
					r := <-pid.Ask(ctx, func(r ReplyTo[bool]) command { return command{Self: r} })
					if r.Err == nil && !r.V {
						return fmt.Errorf("Self() did not work as it should")
					}
					return r.Err
				},
			},
			{name: "Error: Send with the type of a Pid that was decoded as another", call: func(ctx context.Context) error { return wrong.Send(ctx, 1) }, wantErr: true},
			{
				name:    "Error: Ask with the type of a Pid that was decoded as another",
				call:    func(ctx context.Context) error { return (<-wrong.Ask(ctx, func(ReplyTo[int]) int { return 1 })).Err },
				wantErr: true,
			},
			{name: "Error: Send with the type of a Pid that was decoded as another type with the same name", call: func(ctx context.Context) error { return same.Send(ctx, msg{S: "x"}) }, wantErr: true},
			{
				name: "Error: Ask with the type of a Pid that was decoded as another type with the same name",
				call: func(ctx context.Context) error {
					return (<-same.Ask(ctx, func(ReplyTo[int]) msg { return msg{S: "x"} })).Err
				},
				wantErr: true,
			},
			{
				name: "Error: Lookup with another type with the same name",
				call: func(ctx context.Context) error {
					_, err := Lookup[msg](ctx, msgName)
					return err
				},
				wantErr: true,
			},
			{name: "Error: Send with the zero Pid", call: func(ctx context.Context) error { return Pid[command]{}.Send(ctx, command{}) }, wantErr: true},
		}

		for _, test := range tests {
			err := test.call(ctx)
			switch {
			case err == nil && test.wantErr:
				t.Errorf("TestPidType(%s)(%s): got err == nil, want err != nil", test.name, mode)
			case err != nil && !test.wantErr:
				t.Errorf("TestPidType(%s)(%s): got err == %s, want err == nil", test.name, mode, err)
			}
		}
	}
}

func TestSendConcurrent(t *testing.T) {
	t.Parallel()

	ctx, _ := newRuntime(t)
	pid := mustSpawn(t, ctx)
	g := sync.Group{}
	const n = 300
	for i := 1; i <= n; i++ {
		g.Go(ctx, func(ctx context.Context) error { return pid.Send(ctx, command{Append: i}) })
	}
	if err := g.Wait(ctx); err != nil {
		t.Fatalf("TestSendConcurrent: got err == %s, want err == nil", err)
	}
	r := <-pid.Ask(ctx, list)
	sum := 0
	for _, i := range r.V {
		sum += i
	}
	if r.Err != nil || len(r.V) != n || sum != n*(n+1)/2 {
		t.Errorf("TestSendConcurrent: got %d messages with sum %d and err == %v, want %d and %d", len(r.V), sum, r.Err, n, n*(n+1)/2)
	}
}

func TestSendFull(t *testing.T) {
	t.Parallel()

	for mode, ctx := range modes(t, WithCancelGrace(200*time.Millisecond)) {
		pid, err := Spawn(ctx, stubbornFn, struct{}{}, WithMailbox(1))
		if err != nil {
			t.Fatalf("TestSendFull(%s): got err == %s, want err == nil", mode, err)
		}
		if err := pid.Send(ctx, 1); err != nil {
			t.Errorf("TestSendFull(%s): with space: got err == %s, want err == nil", mode, err)
		}
		short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		// Callers tell a full mailbox from failure with context.DeadlineExceeded.
		if err := pid.Send(short, 2); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("TestSendFull(%s): without space: got err == %v, want context.DeadlineExceeded", mode, err)
		}
		cancel()

		// A sender that waits for space must learn that the process ended.
		g := sync.Group{}
		g.Go(ctx, func(ctx context.Context) error { return pid.Send(ctx, 3) })
		if err := pid.Stop(ctx); err != nil {
			t.Errorf("TestSendFull(%s): Stop(): got err == %s, want err == nil", mode, err)
		}
		if err := g.Wait(ctx); err == nil {
			t.Errorf("TestSendFull(%s): to a process that ended: got err == nil, want err != nil", mode)
		}
	}
}

func TestAsk(t *testing.T) {
	t.Parallel()

	for mode, ctx := range modes(t) {
		a, b := mustSpawn(t, ctx), mustSpawn(t, ctx)
		if err := b.Send(ctx, command{Append: 7}); err != nil {
			t.Errorf("TestAsk(%s): Send(): got err == %s, want err == nil", mode, err)
		}

		tests := []struct {
			name    string
			ask     func(ReplyTo[[]int]) command
			want    []int
			wantErr bool
		}{
			{name: "Success: another process replies", ask: func(r ReplyTo[[]int]) command { return command{List: r, Forward: b} }, want: []int{7}},
			{name: "Error: the process ends without a reply", ask: func(ReplyTo[[]int]) command { return command{End: "return"} }, wantErr: true},
			{name: "Error: the process does not exist", ask: list, wantErr: true},
		}

		for _, test := range tests {
			r := <-a.Ask(ctx, test.ask)
			switch {
			case r.Err == nil && test.wantErr:
				t.Errorf("TestAsk(%s)(%s): got err == nil, want err != nil", test.name, mode)
				continue
			case r.Err != nil && !test.wantErr:
				t.Errorf("TestAsk(%s)(%s): got err == %s, want err == nil", test.name, mode, r.Err)
				continue
			case r.Err != nil:
				continue
			}
			if diff := pretty.Compare(test.want, r.V); diff != "" {
				t.Errorf("TestAsk(%s)(%s): -want/+got:\n%s", test.name, mode, diff)
			}
		}
	}
}

func TestAskOrdersDelivery(t *testing.T) {
	t.Parallel()

	for mode, ctx := range modes(t) {
		pid := mustSpawn(t, ctx)
		if err := pid.Send(ctx, command{Append: 1}); err != nil {
			t.Fatalf("TestAskOrdersDelivery(%s): Send(): %v", mode, err)
		}
		built := make(chan struct{})
		reply := pid.Ask(ctx, func(r ReplyTo[[]int]) command {
			close(built)
			return list(r)
		})
		if _, _, closed := chans.TryGet(built); !closed {
			t.Errorf("TestAskOrdersDelivery(%s): Ask returned before building its message", mode)
		}
		if err := pid.Send(ctx, command{Append: 2}); err != nil {
			t.Fatalf("TestAskOrdersDelivery(%s): Send(): %v", mode, err)
		}
		if r := <-reply; r.Err != nil || len(r.V) != 1 || r.V[0] != 1 {
			t.Errorf("TestAskOrdersDelivery(%s): got %+v, want [1]", mode, r)
		}
	}
}

func TestSpawnRejectsOversizedMailbox(t *testing.T) {
	t.Parallel()

	ctx, _ := newRuntime(t, WithShared(1))
	healthy := mustSpawn(t, ctx)
	before := <-healthy.Ask(ctx, osPid)
	if before.Err != nil {
		t.Fatal(before.Err)
	}
	// This count fits in the message limit, but a buffer of that many commands exceeds the byte limit.
	_, err := Spawn(ctx, workerFn, "", WithMailbox(1<<24))
	if !errors.IsType(err, errors.TypeBadArgs) {
		t.Fatalf("Spawn with oversized mailbox = %v, want BadArgs", err)
	}
	if after := <-healthy.Ask(ctx, osPid); after.Err != nil || after.V != before.V {
		t.Fatalf("existing actor after invalid Spawn: got %+v, want worker PID %d", after, before.V)
	}
}

type nestedSpawnExitArgs struct {
	Name    string
	Monitor bool
}

func spawnThenExitFn(ctx context.Context, args nestedSpawnExitArgs) (struct{}, error) {
	var err error
	if args.Monitor {
		_, _, err = SpawnMonitor(ctx, workerFn, "", WithProcName(args.Name))
	} else {
		_, err = Spawn(ctx, workerFn, "", WithProcName(args.Name))
	}
	if err != nil {
		return struct{}{}, err
	}
	os.Exit(23)
	return struct{}{}, nil
}

func TestNestedSpawnSurvivesImmediateCallerExit(t *testing.T) {
	t.Parallel()

	ctx, _ := newRuntime(t, WithPrewarm(2))
	for _, args := range []nestedSpawnExitArgs{{Name: "spawn"}, {Name: "spawn-monitor", Monitor: true}} {
		r := <-Go(ctx, spawnThenExitFn, args)
		if !errors.IsType(r.Err, errors.TypeNodeDown) || !strings.Contains(r.Err.Error(), "exit status 23") {
			t.Fatalf("caller exit = %v, want exit status 23 after successful Spawn", r.Err)
		}
		pid, err := Lookup[command](ctx, args.Name)
		if err != nil {
			t.Fatal(err)
		}
		if r := <-pid.Ask(ctx, osPid); r.Err != nil || r.V == 0 {
			t.Fatalf("child did not survive its caller: %+v", r)
		}
	}
}

func linkThenExitFn(ctx context.Context, peer Pid[command], _ <-chan command) error {
	if err := peer.Link(ctx); err != nil {
		return err
	}
	os.Exit(24)
	return nil
}

func TestLinkSurvivesImmediateCallerExit(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	_, rt := newRuntime(t)
	ctx = Attach(ctx, rt)
	peer, peerExit, err := SpawnMonitor(ctx, workerFn, "")
	if err != nil {
		t.Fatal(err)
	}
	_, callerExit, err := SpawnMonitor(ctx, linkThenExitFn, peer)
	if err != nil {
		t.Fatal(err)
	}
	if exit := <-callerExit; exit.Kind != ExitNodeDown || exit.Err == nil || !strings.Contains(exit.Err.Error(), "exit status 24") {
		t.Fatalf("caller exit = %+v, want exit status 24 after successful Link", exit)
	}
	if exit := <-peerExit; exit.Kind != ExitStopped || !errors.IsType(exit.Err, errors.TypeLink) {
		t.Fatalf("peer exit = %+v, want a stop caused by the link", exit)
	}
}

func TestSpawnMonitor(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		arg  string // Ends right away if set.
		end  string // Otherwise ends after receiving this.
		want ExitKind
	}{
		{name: "Success: returns right away", arg: "return", want: ExitNormal},
		{name: "Success: returns later", end: "return", want: ExitNormal},
		{name: "Error: fails right away", arg: "error", want: ExitError},
		{name: "Error: fails later", end: "error", want: ExitError},
		{name: "Error: panics", arg: "panic", want: ExitPanic},
		{name: "Error: the OS process exits right away", arg: "exit", want: ExitNodeDown},
		{name: "Error: the OS process exits later", end: "exit", want: ExitNodeDown},
	}

	for _, test := range tests {
		for mode, ctx := range modes(t) {
			pid, ch, err := SpawnMonitor(ctx, workerFn, test.arg)
			if err != nil {
				t.Errorf("TestSpawnMonitor(%s)(%s): got err == %s, want err == nil", test.name, mode, err)
				continue
			}
			if test.end != "" {
				second, err := pid.Monitor(ctx)
				if err != nil {
					t.Errorf("TestSpawnMonitor(%s)(%s): Monitor(): got err == %s, want err == nil", test.name, mode, err)
					continue
				}
				// A message that crashes the receiver can be reported as lost.
				if err := pid.Send(ctx, command{End: test.end}); err != nil && !(test.end == "exit" && errors.IsType(err, errors.TypeNodeDown)) {
					t.Errorf("TestSpawnMonitor(%s)(%s): Send(): got err == %s, want err == nil", test.name, mode, err)
				}
				if got := <-second; got.Kind != test.want {
					t.Errorf("TestSpawnMonitor(%s)(%s): Monitor(): got %v, want %v", test.name, mode, got, test.want)
				}
			}
			got := <-ch
			if got.Kind != test.want || (got.Err == nil) != (test.want == ExitNormal) {
				t.Errorf("TestSpawnMonitor(%s)(%s): got %v, want %v", test.name, mode, got, test.want)
			}
			late, err := pid.Monitor(ctx)
			if err != nil {
				t.Errorf("TestSpawnMonitor(%s)(%s): Monitor() after the end: got err == %s, want err == nil", test.name, mode, err)
				continue
			}
			if got := <-late; got.Kind != ExitNoProc {
				t.Errorf("TestSpawnMonitor(%s)(%s): Monitor() after the end: got %v, want %v", test.name, mode, got, ExitNoProc)
			}
		}
	}
}

func TestSpawnLifetime(t *testing.T) {
	t.Parallel()

	for mode, ctx := range modes(t) {
		spawnCtx, cancel := context.WithCancel(ctx)
		pid, monitor, err := SpawnMonitor(spawnCtx, workerFn, "")
		if err != nil {
			t.Fatalf("TestSpawnLifetime(%s): got err == %s, want err == nil", mode, err)
		}
		cancel()
		if exit, ok := <-monitor; ok {
			t.Errorf("TestSpawnLifetime(%s): after cancel: got %v, want a closed channel", mode, exit)
		}
		if !isRunning(ctx, pid) {
			t.Errorf("TestSpawnLifetime(%s): process ended with the Context it was spawned with", mode)
		}
		if _, err := Spawn(spawnCtx, workerFn, ""); err == nil {
			t.Errorf("TestSpawnLifetime(%s): with a Context that ended: got err == nil, want err != nil", mode)
		}

		r := <-Go(ctx, spawnsFn, struct{}{})
		if r.Err != nil {
			t.Fatalf("TestSpawnLifetime(%s): got err == %s, want err == nil", mode, r.Err)
		}
		if !isRunning(ctx, r.V) {
			t.Errorf("TestSpawnLifetime(%s): process ended with the one that spawned it", mode)
		}
	}
}

func TestStop(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		spawn        func(ctx context.Context) (stop func(context.Context) error, ch <-chan Exit, err error)
		want         ExitKind
		wantIfShared ExitKind
		wantPanic    bool // The error says that it panicked.
	}{
		{
			name: "Success: the function returns",
			spawn: func(ctx context.Context) (func(context.Context) error, <-chan Exit, error) {
				pid, ch, err := SpawnMonitor(ctx, otherFn, struct{}{})
				return pid.Stop, ch, err
			},
			want:         ExitStopped,
			wantIfShared: ExitStopped,
		},
		{
			name: "Success: the function does not return",
			spawn: func(ctx context.Context) (func(context.Context) error, <-chan Exit, error) {
				pid, ch, err := SpawnMonitor(ctx, stubbornFn, struct{}{})
				return pid.Stop, ch, err
			},
			want:         ExitKilled,
			wantIfShared: ExitAbandoned,
		},
		{
			// It ended because it was stopped, which a supervisor must tell from a panic of its own.
			name: "Success: the function panics once stopped",
			spawn: func(ctx context.Context) (func(context.Context) error, <-chan Exit, error) {
				pid, ch, err := SpawnMonitor(ctx, panicsWhenStoppedFn, struct{}{})
				return pid.Stop, ch, err
			},
			want:         ExitStopped,
			wantIfShared: ExitStopped,
			wantPanic:    true,
		},
	}

	for _, test := range tests {
		for mode, ctx := range modes(t, WithCancelGrace(200*time.Millisecond)) {
			stop, ch, err := test.spawn(ctx)
			if err != nil {
				t.Errorf("TestStop(%s)(%s): got err == %s, want err == nil", test.name, mode, err)
				continue
			}
			for i := 0; i < 2; i++ { // Stopping what is gone is fine.
				if err := stop(ctx); err != nil {
					t.Errorf("TestStop(%s)(%s): got err == %s, want err == nil", test.name, mode, err)
				}
			}
			want := test.want
			if mode == "shared" {
				want = test.wantIfShared
			}
			got := <-ch
			if got.Kind != want {
				t.Errorf("TestStop(%s)(%s): got %v, want %v", test.name, mode, got, want)
			}
			if test.wantPanic && !errors.IsType(got.Err, errors.TypePanic) {
				t.Errorf("TestStop(%s)(%s): got err == %v, want one of type TypePanic", test.name, mode, got.Err)
			}
		}
	}
}

func TestLink(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		spawn        string
		endParent    string // Otherwise the child is ended.
		endChild     string
		wantSurvivor bool
	}{
		{name: "Success: WithLink, parent fails", spawn: "link", endParent: "error"},
		{name: "Success: WithLink, parent returns", spawn: "link", endParent: "return", wantSurvivor: true},
		{name: "Success: WithLink, child fails", spawn: "link", endChild: "error"},
		{name: "Success: WithLink, child returns", spawn: "link", endChild: "return", wantSurvivor: true},
		{name: "Success: Pid.Link, parent fails", spawn: "Link", endParent: "panic"},
		{name: "Success: Pid.Link, child fails", spawn: "Link", endChild: "panic"},
		{name: "Success: WithOwner, parent returns", spawn: "owner", endParent: "return"},
		{name: "Success: WithOwner, child fails", spawn: "owner", endChild: "error", wantSurvivor: true},
		{name: "Success: no relation, parent fails", spawn: "none", endParent: "error", wantSurvivor: true},
	}

	isolated, _ := newRuntime(t)
	shared, _ := newRuntime(t, WithShared(2))
	for _, test := range tests {
		for mode, ctx := range map[string]context.Context{"isolated": isolated, "shared": shared} {
			parent := mustSpawn(t, ctx)
			r := <-parent.Ask(ctx, func(r ReplyTo[Pid[command]]) command { return command{Spawn: test.spawn, Spawned: r} })
			if r.Err != nil {
				t.Errorf("TestLink(%s)(%s): got err == %s, want err == nil", test.name, mode, r.Err)
				continue
			}

			ends, how, survivor := parent, test.endParent, r.V
			if test.endChild != "" {
				ends, how, survivor = r.V, test.endChild, parent
			}
			ended, err := ends.Monitor(ctx)
			if err != nil {
				t.Errorf("TestLink(%s)(%s): Monitor(): got err == %s, want err == nil", test.name, mode, err)
				continue
			}

			if test.wantSurvivor {
				if err := ends.Send(ctx, command{End: how}); err != nil {
					t.Errorf("TestLink(%s)(%s): Send(): got err == %s, want err == nil", test.name, mode, err)
				}
				<-ended
				time.Sleep(50 * time.Millisecond) // There is no event for something not happening.
				if !isRunning(ctx, survivor) {
					t.Errorf("TestLink(%s)(%s): the other process ended, want it to survive", test.name, mode)
				}
				continue
			}

			stopped, err := survivor.Monitor(ctx)
			if err != nil {
				t.Errorf("TestLink(%s)(%s): Monitor(): got err == %s, want err == nil", test.name, mode, err)
				continue
			}
			if err := ends.Send(ctx, command{End: how}); err != nil {
				t.Errorf("TestLink(%s)(%s): Send(): got err == %s, want err == nil", test.name, mode, err)
			}
			// Functions tell a link from other reasons to stop by this type, see Pid.Link().
			if got := <-stopped; got.Kind != ExitStopped || !errors.IsType(got.Err, errors.TypeLink) {
				t.Errorf("TestLink(%s)(%s): got %v, want %v because of a link", test.name, mode, got, ExitStopped)
			}
		}
	}
}

func TestLinkOutsideProcess(t *testing.T) {
	t.Parallel()

	ctx, _ := newRuntime(t, WithShared(1))
	pid := mustSpawn(t, ctx, WithOwner()) // Allowed in the original process.
	if err := pid.Link(ctx); err == nil {
		t.Errorf("TestLinkOutsideProcess: Link(): got err == nil, want err != nil")
	}
	if _, err := Spawn(ctx, workerFn, "", WithLink()); err == nil {
		t.Errorf("TestLinkOutsideProcess: WithLink(): got err == nil, want err != nil")
	}
	if _, err := Self[command](ctx); err == nil {
		t.Errorf("TestLinkOutsideProcess: Self(): got err == nil, want err != nil")
	}
}

func TestLookup(t *testing.T) {
	t.Parallel()

	for mode, ctx := range modes(t) {
		for i := 0; i < 3; i++ { // The name must be free as soon as a monitor knows that the process ended.
			pid, exit, err := SpawnMonitor(ctx, workerFn, "", WithProcName("a"))
			if err != nil {
				t.Fatalf("TestLookup(%s): got err == %s, want err == nil", mode, err)
			}
			got, err := Lookup[command](ctx, "a")
			if err != nil || got != pid {
				t.Errorf("TestLookup(%s): got (%v, %v), want (%v, nil)", mode, got, err, pid)
			}
			if _, err := Lookup[int](ctx, "a"); err == nil {
				t.Errorf("TestLookup(%s): other message type: got err == nil, want err != nil", mode)
			}
			if _, err := Spawn(ctx, workerFn, "", WithProcName("a")); err == nil {
				t.Errorf("TestLookup(%s): name that is taken: got err == nil, want err != nil", mode)
			}
			if err := pid.Send(ctx, command{End: "return"}); err != nil {
				t.Errorf("TestLookup(%s): Send(): got err == %s, want err == nil", mode, err)
			}
			<-exit
			if _, err := Lookup[command](ctx, "a"); err == nil {
				t.Errorf("TestLookup(%s): process that ended: got err == nil, want err != nil", mode)
			}
		}
	}
}

func TestAttrs(t *testing.T) {
	t.Parallel()

	ctx, _ := newRuntime(t)
	ctx = context.AddAttrs(
		ctx, slog.String("s", "x"), slog.Int("i", -1), slog.Uint64("u", 1<<63), slog.Float64("f", 1.5), slog.Bool("b", true),
		slog.Duration("d", time.Second), slog.Time("t", time.Unix(0, 0).UTC()), slog.Group("g", slog.Int("n", 1)), slog.Any("a", []int{1, 2}),
	)
	want, _ := attrsFn(ctx, struct{}{})
	want[len(want)-1] = "String a=[1 2]" // Other types cross as text.
	r := <-Go(ctx, attrsFn, struct{}{})
	if r.Err != nil {
		t.Fatalf("TestAttrs: got err == %s, want err == nil", r.Err)
	}
	if diff := pretty.Compare(want, r.V); diff != "" {
		t.Errorf("TestAttrs: -want/+got:\n%s", diff)
	}
}

func BenchmarkActor(b *testing.B) {
	ctx := context.Background()
	r, err := New(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer r.Close(ctx)
	ctx = Attach(ctx, r)
	pid, err := Spawn(ctx, workerFn, "")
	if err != nil {
		b.Fatal(err)
	}
	b.Run(
		"Send",
		func(b *testing.B) {
			for b.Loop() {
				if err := pid.Send(ctx, command{}); err != nil {
					b.Fatal(err)
				}
			}
		},
	)
	b.Run(
		"Ask",
		func(b *testing.B) {
			for b.Loop() {
				if r := <-pid.Ask(ctx, osPid); r.Err != nil {
					b.Fatal(r.Err)
				}
			}
		},
	)
}

// quitMsg is a question that quitFn never answers.
type quitMsg struct {
	Reply ReplyTo[int]
}

// quitFn ends after its first message, without replying to it.
func quitFn(ctx context.Context, _ struct{}, mailbox <-chan quitMsg) error {
	<-mailbox
	return nil
}

// localFn sends to processes in its own OS process, which a node delivers without a stream. It returns an error if what
// happens is not what how expects.
func localFn(ctx context.Context, how string) (struct{}, error) {
	switch how {
	case "send":
		pid, err := Spawn(ctx, workerFn, "")
		if err != nil {
			return struct{}{}, err
		}
		r := <-pid.Ask(ctx, osPid)
		switch {
		case r.Err != nil:
			return struct{}{}, r.Err
		case r.V != os.Getpid():
			return struct{}{}, fmt.Errorf("the process runs in OS process %d, not in this one, %d", r.V, os.Getpid())
		}
		for i := 1; i <= 3; i++ {
			if err := pid.Send(ctx, command{Append: i}); err != nil {
				return struct{}{}, err
			}
		}
		reply := pid.Ask(ctx, list)
		if err := pid.Send(ctx, command{Append: 4}); err != nil {
			return struct{}{}, err
		}
		got := <-reply
		if got.Err != nil {
			return struct{}{}, got.Err
		}
		if diff := pretty.Compare([]int{1, 2, 3}, got.V); diff != "" {
			return struct{}{}, fmt.Errorf("-want/+got:\n%s", diff)
		}
	case "copy":
		pid, err := Spawn(ctx, echoActorFn, struct{}{})
		if err != nil {
			return struct{}{}, err
		}
		data := []byte{1, 2, 3}
		got := <-pid.Ask(ctx, askEcho(data))
		switch {
		case got.Err != nil:
			return struct{}{}, got.Err
		case len(got.V) != len(data) || &got.V[0] == &data[0]:
			return struct{}{}, fmt.Errorf("the reply %v is not a copy of %v", got.V, data)
		}
	case "full":
		pid, err := Spawn(ctx, stubbornFn, struct{}{}, WithMailbox(0))
		if err != nil {
			return struct{}{}, err
		}
		short, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
		defer cancel()
		// Nobody receives, so this waits until the Context ends.
		if err := pid.Send(short, 1); !errors.Is(err, context.DeadlineExceeded) {
			return struct{}{}, fmt.Errorf("Send to a full mailbox: got err == %v, want context.DeadlineExceeded", err)
		}
	case "noreply":
		pid, err := Spawn(ctx, quitFn, struct{}{})
		if err != nil {
			return struct{}{}, err
		}
		// Ask promises this type for a process that ends without replying.
		r := <-pid.Ask(ctx, func(r ReplyTo[int]) quitMsg { return quitMsg{Reply: r} })
		if !errors.IsType(r.Err, errors.TypeNoReply) {
			return struct{}{}, fmt.Errorf("Ask a process that ends without replying: got err == %v, want errors.TypeNoReply", r.Err)
		}
	case "missing":
		pid, err := Spawn(ctx, workerFn, "")
		if err != nil {
			return struct{}{}, err
		}
		pid.ID += 1000
		return struct{}{}, pid.Send(ctx, command{Append: 1})
	}
	return struct{}{}, nil
}

// TestLocal tests messages to processes that run in the OS process of the sender.
func TestLocal(t *testing.T) {
	t.Parallel()

	ctx, _ := newRuntime(t, WithShared(1))
	tests := []struct {
		name    string
		how     string
		wantErr bool
	}{
		{name: "Success: Send and Ask", how: "send"},
		{name: "Success: a reply is a copy", how: "copy"},
		{name: "Success: Send to a full mailbox waits until the Context ends", how: "full"},
		{name: "Success: Ask a process that ends without replying", how: "noreply"},
		{name: "Error: Send to a process that does not exist", how: "missing", wantErr: true},
	}
	for _, test := range tests {
		r := <-Go(ctx, localFn, test.how)
		switch {
		case r.Err == nil && test.wantErr:
			t.Errorf("TestLocal(%s): got err == nil, want err != nil", test.name)
		case r.Err != nil && !test.wantErr:
			t.Errorf("TestLocal(%s): got err == %s, want err == nil", test.name, r.Err)
		}
	}
}

// linkFirst makes the next linked spawn in this process link to the process it started before it follows it, as a Link()
// that races with it would.
var linkFirst atomic.Bool

func init() {
	testHookLinkedSpawn = func(ctx context.Context, addr wire.Addr) {
		if linkFirst.CompareAndSwap(true, false) {
			if err := pidOf[command](addr).Link(ctx); err != nil {
				panic(err)
			}
		}
	}
}

func returnsSoonFn(ctx context.Context, d time.Duration, _ <-chan command) error {
	time.Sleep(d)
	return nil
}

// spawnMonitorLinkedRaceFn spawns a linked process while a Link() links them first, and checks that the monitor of
// SpawnMonitor still reports how it ends.
func spawnMonitorLinkedRaceFn(ctx context.Context, _ struct{}, _ <-chan command) error {
	linkFirst.Store(true)
	_, monitor, err := SpawnMonitor(ctx, returnsSoonFn, 500*time.Millisecond, WithLink())
	if err != nil {
		return err
	}
	select {
	case exit, ok := <-monitor:
		if !ok {
			return fmt.Errorf("the monitor of a linked spawn closed without how the process ended")
		}
		if exit.Kind != ExitNormal {
			return fmt.Errorf("the monitor of a linked spawn: got %v, want %v", exit.Kind, ExitNormal)
		}
		return nil
	case <-time.After(10 * time.Second):
		return fmt.Errorf("the monitor of a linked spawn did not report the end of the process")
	}
}

func TestSpawnMonitorLinkedWhileLinking(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	_, rt := newRuntime(t)
	ctx = Attach(ctx, rt)
	_, exit, err := SpawnMonitor(ctx, spawnMonitorLinkedRaceFn, struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	if e := <-exit; e.Kind != ExitNormal {
		t.Fatalf("TestSpawnMonitorLinkedWhileLinking: got %v (%v), want %v", e.Kind, e.Err, ExitNormal)
	}
}
