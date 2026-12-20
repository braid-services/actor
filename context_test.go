package actor_test

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"braid.services/actor"
	"braid.services/actor/internal/testpb"
	"braid.services/proc"
	"braid.services/proc/proctest"
)

// handled is what a handler's context told it.
type handled struct {
	self, parent, sender proc.PID
	md                   string
	deadline             bool
}

func report(ctx context.Context) handled {
	_, ok := ctx.Deadline()
	self := proc.Self(ctx)
	return handled{self.PID(), self.Parent(), proc.Sender(ctx), proc.MetadataFrom(ctx)["k"], ok}
}

// probe reports the context of each handler, and of a worker's fn. A call
// of 1 it keeps unanswered, and hands over its context; one of 2 a worker
// answers.
type probe struct {
	seen chan handled
	kept chan context.Context
	w    *actor.Workers
	held []actor.Pending
}

func (pr *probe) Init(ctx context.Context) error {
	pr.seen <- report(ctx)
	return nil
}

func (pr *probe) HandleMessage(ctx context.Context, _ *testpb.Ping) error {
	pr.seen <- report(ctx)
	return nil
}

func (pr *probe) HandleCall(ctx context.Context, ping *testpb.Ping) (proto.Message, error) {
	pr.seen <- report(ctx)
	switch ping.GetN() {
	case 1:
		pr.held = append(pr.held, actor.Later(ctx))
		pr.kept <- ctx
		return nil, actor.ErrNoReply
	case 2:
		return nil, pr.w.ReplyLater(ctx, func(ctx context.Context) (*testpb.Pong, error) {
			pr.seen <- report(ctx)
			return &testpb.Pong{}, nil
		})
	case 4:
		return nil, replyError{ctx}
	}
	return &testpb.Pong{}, nil
}

// proc formats the error after HandleCall has returned.
type replyError struct{ context.Context }

func (e replyError) Error() string { return fmt.Sprint(e.Err()) }

// Guards I23.
func TestCallContextEndsBeforeReply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		addr, err := n.Spawn(actor.Run(&probe{seen: make(chan handled, 2)}))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := addr.Call[*testpb.Pong](t.Context(), n, &testpb.Ping{N: 4}); !errors.Is(err, context.Canceled) {
			t.Fatalf("context when formatting the reply: %v", err)
		}
	})
}

// Guards I23.
func TestAHandlersContextIsItsMessages(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		pr := &probe{seen: make(chan handled, 8), kept: make(chan context.Context, 1), w: actor.NewWorkers(1)}
		addr, err := a.Spawn(actor.Run[*testpb.Ping](pr))
		if err != nil {
			t.Fatal(err)
		}
		if h := within(t, pr.seen); h != (handled{self: addr.PID()}) {
			t.Fatalf("Init's context: %+v", h)
		}
		// From a process of another node, with metadata: a message, then a
		// call with a deadline.
		from, err := b.Spawn(func(p *proc.Process[proto.Message]) error {
			ctx := proc.WithMetadata(p.Context(), proc.Metadata{"k": "v"})
			if err := addr.Send(ctx, p, &testpb.Ping{}); err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(ctx, time.Minute)
			defer cancel()
			_, err := addr.Call[*testpb.Pong](ctx, p, &testpb.Ping{N: 3})
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		want := handled{self: addr.PID(), sender: from.PID(), md: "v"}
		if h := within(t, pr.seen); h != want {
			t.Fatalf("HandleMessage's context: %+v, not %+v", h, want)
		}
		want.deadline = true
		if h := within(t, pr.seen); h != want {
			t.Fatalf("HandleCall's context: %+v, not %+v", h, want)
		}
		// A worker's fn: the worker, spawned by the actor, and the call's
		// sender, metadata and deadline.
		ctx, cancel := context.WithTimeout(proc.WithMetadata(t.Context(), proc.Metadata{"k": "w"}), time.Minute)
		defer cancel()
		if _, err := addr.Call[*testpb.Pong](ctx, a, &testpb.Ping{N: 2}); err != nil {
			t.Fatal(err)
		}
		within(t, pr.seen) // HandleCall's
		if h := within(t, pr.seen); h.self == addr.PID() || h.parent != addr.PID() || h.sender != a.PID() || h.md != "w" || !h.deadline {
			t.Fatalf("a worker's context: %+v", h)
		}
		// A call's context ends as HandleCall returns, its caller's with no
		// deadline too; the call kept for later is answered ErrNoProc when
		// the actor exits.
		held := make(chan error, 1)
		go func() {
			_, err := addr.Call[*testpb.Pong](t.Context(), a, &testpb.Ping{N: 1})
			held <- err
		}()
		within(t, pr.seen)
		kept := within(t, pr.kept)
		synctest.Wait() // HandleCall has returned
		if !errors.Is(kept.Err(), context.Canceled) {
			t.Fatalf("a call's context after HandleCall: %v", kept.Err())
		}
		// The kept call's Context is the call's still, over another parent.
		later, stop := pr.held[0].Context(t.Context())
		if from := proc.Sender(later); from != a.PID() || later.Err() != nil {
			t.Fatalf("a kept call's context: from %v, %v", from, later.Err())
		}
		stop()
		_ = a.Exit(t.Context(), addr, "bye")
		if err := within(t, held); !errors.Is(err, proc.ErrNoProc) {
			t.Fatalf("a held call when the actor exits: %v", err)
		}
		// A context of no call has nothing to answer later, and of no process
		// logs on the default logger.
		if err := actor.Later(t.Context()).Reply(&testpb.Pong{}, nil); !errors.Is(err, proc.ErrNotCall) {
			t.Fatalf("Later of no call: %v", err)
		}
		if ctx, stop := actor.Later(t.Context()).Context(t.Context()); ctx != t.Context() {
			t.Fatal("the Context of no call is not its parent")
		} else {
			stop()
		}
		if actor.Log(t.Context()) != slog.Default() {
			t.Fatal("Log of no process")
		}
	})
}

// Lifecycle and call methods taking the process, which the loop would
// never call.
type (
	oldInit      struct{ plain }
	oldTerminate struct{ plain }
	oldDown      struct{ plain }
	oldExited    struct{ plain }
	oldCall      struct{ plain }
)

func (oldInit) Init(*P) error                               { return nil }
func (oldTerminate) Terminate(*P, error)                    {}
func (oldDown) HandleDown(*P, proc.Down) error              { return nil }
func (oldExited) HandleExited(*P, proc.Exited) error        { return nil }
func (oldCall) HandleCall(*P, proc.Msg[*testpb.Ping]) error { return nil }

// A method named as an optional interface's, of another signature, is
// refused when the handler is run, not left uncalled.
// Guards I24.
func TestAMistypedMethodPanics(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func()
	}{
		{"Init", func() { actor.Run[*testpb.Ping](oldInit{}) }},
		{"Terminate", func() { actor.Run[*testpb.Ping](oldTerminate{}) }},
		{"HandleDown", func() { actor.Run[*testpb.Ping](oldDown{}) }},
		{"HandleExited", func() { actor.Run[*testpb.Ping](oldExited{}) }},
		{"HandleCall", func() { actor.Run[*testpb.Ping](oldCall{}) }},
		{"Init", func() { actor.Serve(oldInit{}, sumCallOf, sumMessageOf) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if r := fmt.Sprint(recover()); !strings.Contains(r, "has a method "+tc.name+", which the loop does not call") {
					t.Fatalf("recovered %q", r)
				}
			}()
			tc.run()
		})
	}
}

// own has methods of the lifecycle's names that are its own, an embedded
// list.List's Init among them.
type own struct {
	plain
	list.List
}

func (own) Terminate(string) {}

// Process is a type of the test's own, named as proc's.
type Process[T any] struct{}

func (own) HandleDown(*Process[int]) {}

// Another of proc's types is not the process.
func (own) HandleExited(*proc.Node) {}

// A method of a lifecycle's name not taking the process, proc's, is the
// handler's own, and runs nothing; a nil handler is refused by name.
// Guards I24.
func TestAHandlersOwnMethodIsLeftAlone(t *testing.T) {
	actor.Run[*testpb.Ping](&own{})
	defer func() {
		if r := fmt.Sprint(recover()); r != "actor: the handler is nil" {
			t.Fatalf("recovered %q", r)
		}
	}()
	actor.Run[*testpb.Ping](nil)
}

func sumCallOf(oldInit, context.Context, *testpb.Ping) (proto.Message, error) { return nil, nil }
func sumMessageOf(oldInit, context.Context, *testpb.Ping) error               { return nil }
