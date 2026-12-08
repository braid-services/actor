package actor_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/actor"
	"braid.services/proc"
)

// newNode is a node with no peers, for an example, and what stops it.
func newNode() (*proc.Node, func()) {
	node, err := proc.NewNode(proc.Config{Name: "a", Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		panic(err)
	}
	return node, func() {
		if err := node.Stop(context.Background()); err != nil {
			panic(err)
		}
	}
}

// Tally adds up the numbers sent to it and answers a call with the total.
// A negative number is a bug in its sender: it fails.
type Tally struct{ total int64 }

func (t *Tally) HandleMessage(_ context.Context, n *wrapperspb.Int64Value) error {
	if n.GetValue() < 0 {
		return errors.New("a negative number")
	}
	t.total += n.GetValue()
	return nil
}

func (t *Tally) HandleCall(context.Context, *wrapperspb.Int64Value) (proto.Message, error) {
	return wrapperspb.Int64(t.total), nil
}

func newTally() *Tally { return &Tally{} }

// An actor is a struct whose methods handle its mailbox; Run makes it a
// process function.
func Example() {
	ctx := context.Background()
	node, stop := newNode()
	defer stop()

	tally, err := node.Spawn(actor.Run(newTally()))
	if err != nil {
		panic(err)
	}
	for _, v := range []int64{1, 2, 3} {
		_ = tally.Send(ctx, node, wrapperspb.Int64(v))
	}
	// One sender's messages arrive in order, so the call comes after them.
	total, err := tally.Call[*wrapperspb.Int64Value](ctx, node, wrapperspb.Int64(0))
	fmt.Println(total.GetValue(), err)
	// Output: 6 <nil>
}

// A supervisor restarts a child that fails, from a fresh handler.
func ExampleSupervise() {
	ctx := context.Background()
	node, stop := newNode()
	defer stop()

	sup, err := actor.Supervise(node, actor.Spec{Children: []actor.ChildSpec{
		actor.Child("tally", newTally),
	}})
	if err != nil {
		panic(err)
	}
	tally := proc.Named[*wrapperspb.Int64Value]("a", "tally")
	_ = tally.Send(ctx, node, wrapperspb.Int64(5))
	first, ok := node.Whereis("tally")
	if !ok {
		panic("no tally")
	}
	_ = tally.Send(ctx, node, wrapperspb.Int64(-1)) // it fails
	// Wait answers ErrNoProc when the process has exited already.
	if _, err := node.Wait(ctx, first); err != nil && !errors.Is(err, proc.ErrNoProc) {
		panic(err)
	}

	// StartChild of a running child's name answers its PID: here once the
	// supervisor has restarted it.
	second, err := actor.StartChild(ctx, node, sup, actor.Child("tally", newTally))
	fmt.Println(second != first, errors.Is(err, actor.ErrAlreadyStarted))
	total, err := tally.Call[*wrapperspb.Int64Value](ctx, node, wrapperspb.Int64(0))
	fmt.Println(total.GetValue(), err)
	// Output:
	// true true
	// 0 <nil>
}

// A supervisor keeps a pool of anonymous children, started as they are
// needed and stopped when they are not.
func ExampleStartChild() {
	ctx := context.Background()
	node, stop := newNode()
	defer stop()

	sup, err := actor.Supervise(node, actor.Spec{})
	if err != nil {
		panic(err)
	}
	pid, err := actor.StartChild(ctx, node, sup, actor.Child("", newTally).WithRestart(actor.Temporary))
	if err != nil {
		panic(err)
	}
	kids, err := actor.Children(ctx, node, sup)
	fmt.Println(len(kids), err, kids[0].PID == pid)
	if err := actor.StopChild(ctx, node, sup, pid); err != nil {
		panic(err)
	}
	kids, err = actor.Children(ctx, node, sup)
	fmt.Println(len(kids), err)
	// Output:
	// 1 <nil> true
	// 0 <nil>
}

var errNoName = errors.New("a tally needs a name")

// A factory starts children from an argument that crosses the wire, so any
// node may ask for one; what it refuses is the caller's error.
func ExampleChildFactory() {
	ctx := context.Background()
	node, stop := newNode()
	defer stop()

	sup, err := actor.Supervise(node, actor.Spec{Factories: map[string]actor.Factory{
		"tally": actor.ChildFactory(func(name *wrapperspb.StringValue) (actor.ChildSpec, error) {
			if name.GetValue() == "" {
				return actor.ChildSpec{}, errNoName
			}
			return actor.Child(name.GetValue(), newTally).WithRestart(actor.Temporary), nil
		}),
	}})
	if err != nil {
		panic(err)
	}
	pid, err := actor.StartChildFrom(ctx, node, sup, "tally", wrapperspb.String("t1"))
	registered, _ := node.Whereis("t1")
	fmt.Println(pid == registered, err)
	_, err = actor.StartChildFrom(ctx, node, sup, "tally", wrapperspb.String(""))
	fmt.Println(errors.Is(err, errNoName))
	// Output:
	// true <nil>
	// true
}

// Upper answers each call from a worker, so a slow answer holds up neither
// the actor nor the calls behind it. It takes no messages but calls.
type Upper struct {
	actor.CallsOnly[*wrapperspb.StringValue]
	workers *actor.Workers
}

func (u *Upper) HandleCall(ctx context.Context, s *wrapperspb.StringValue) (proto.Message, error) {
	return nil, u.workers.ReplyLater(ctx, func(context.Context) (*wrapperspb.StringValue, error) {
		return wrapperspb.String(strings.ToUpper(s.GetValue())), nil // a slow lookup, say
	})
}

func ExampleWorkers_ReplyLater() {
	ctx := context.Background()
	node, stop := newNode()
	defer stop()

	upper, err := node.Spawn(actor.Run(&Upper{workers: actor.NewWorkers(8)}))
	if err != nil {
		panic(err)
	}
	r, err := upper.Call[*wrapperspb.StringValue](ctx, node, wrapperspb.String("hello"))
	fmt.Println(r.GetValue(), err)
	// Output: HELLO <nil>
}

// GreeterHandler and its dispatch are what protoc-gen-braid writes for a
// contract `service Greeter { rpc Greet(StringValue) returns
// (StringValue); }`, written here by hand.
type GreeterHandler interface {
	Greet(ctx context.Context, req *wrapperspb.StringValue) (*wrapperspb.StringValue, error)
}

func handleGreeterCall(s GreeterHandler, ctx context.Context, m proto.Message) (proto.Message, error) {
	if req, ok := m.(*wrapperspb.StringValue); ok {
		return s.Greet(ctx, req)
	}
	return nil, proc.ErrType
}

func handleGreeterMessage(_ GreeterHandler, ctx context.Context, m proto.Message) error {
	actor.Log(ctx).Warn("greeter: dropped a message that is not one of its sends", "from", proc.Sender(ctx), "type", proto.MessageName(m))
	return nil
}

// greeter implements the contract, and nothing else.
type greeter struct{}

func (greeter) Greet(_ context.Context, req *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
	return wrapperspb.String("hello, " + req.GetValue()), nil
}

// A contract's handler runs as an actor with its dispatch functions, and
// writes no HandleCall or HandleMessage of its own.
func ExampleServe() {
	ctx := context.Background()
	node, stop := newNode()
	defer stop()

	var h GreeterHandler = greeter{}
	addr, err := node.Spawn(actor.Serve(h, handleGreeterCall, handleGreeterMessage))
	if err != nil {
		panic(err)
	}
	r, err := addr.Call[*wrapperspb.StringValue](ctx, node, wrapperspb.String("world"))
	fmt.Println(r.GetValue(), err)
	// Output: hello, world <nil>
}

// Pair holds each call until a second comes, then answers each caller
// with the other's name.
type Pair struct {
	actor.CallsOnly[*wrapperspb.StringValue]
	first   string
	waiting *actor.Pending
}

func (p *Pair) HandleCall(ctx context.Context, name *wrapperspb.StringValue) (proto.Message, error) {
	if p.waiting == nil {
		later := actor.Later(ctx)
		p.first, p.waiting = name.GetValue(), &later
		return nil, actor.ErrNoReply
	}
	_ = p.waiting.Reply(name, nil)
	p.waiting = nil
	return wrapperspb.String(p.first), nil
}

// A call answered later: the first caller waits for the second.
func ExampleLater() {
	ctx := context.Background()
	node, stop := newNode()
	defer stop()

	pair, err := node.Spawn(actor.Run(&Pair{}))
	if err != nil {
		panic(err)
	}
	met := func(name string) <-chan string {
		ch := make(chan string, 1)
		go func() {
			r, err := pair.Call[*wrapperspb.StringValue](ctx, node, wrapperspb.String(name))
			ch <- fmt.Sprint(name, " met ", r.GetValue(), " ", err)
		}()
		return ch
	}
	ann, bob := met("ann"), met("bob")
	fmt.Println(<-ann)
	fmt.Println(<-bob)
	// Output:
	// ann met bob <nil>
	// bob met ann <nil>
}
