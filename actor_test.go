package actor_test

import (
	"context"
	"fmt"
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

// plain handles messages only.
type plain struct{ seen chan int64 }

func (p plain) HandleMessage(_ context.Context, ping *testpb.Ping) error {
	p.seen <- ping.GetN()
	return nil
}

// Guards I16.
func TestRunLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		n := c.Node("a")
		h := &counter{}
		addr, err := n.Spawn(actor.Run[*testpb.Ping](h))
		if err != nil {
			t.Fatal(err)
		}
		downs := watch(t, n, addr)
		for range 3 {
			_ = addr.Send(t.Context(), n, &testpb.Ping{N: 1})
		}
		if r, err := addr.Call[*testpb.Pong](t.Context(), n, &testpb.Ping{}); err != nil || r.GetN() != 3 {
			t.Fatalf("call: %v %v", r, err)
		}
		// An error from HandleCall goes to the caller; the actor carries on.
		if _, err := addr.Call[*testpb.Pong](t.Context(), n, &testpb.Ping{N: -1}); err == nil || err.Error() != "bad call" {
			t.Fatalf("call error: %v", err)
		}
		// A deferred reply, from another goroutine.
		if r, err := addr.Call[*testpb.Pong](t.Context(), n, &testpb.Ping{N: -4}); err != nil || r.GetN() != 42 {
			t.Fatalf("deferred: %v %v", r, err)
		}
		// ErrStop from a call replies first, then stops normally.
		if r, err := addr.Call[*testpb.Pong](t.Context(), n, &testpb.Ping{N: -2}); err != nil || r.GetN() != 3 {
			t.Fatalf("stop call: %v %v", r, err)
		}
		if d := within(t, downs); d.Reason != proc.ReasonNormal {
			t.Fatalf("%+v", d)
		}
		if got := h.Log(); got != "init; terminate" {
			t.Fatalf("log: %s", got)
		}
	})
}

// Guards I16.
func TestRunExits(t *testing.T) {
	cases := []struct {
		name   string
		act    func(n *proc.Node, a proc.Addr[*testpb.Ping])
		reason string
		log    string
	}{
		{"message error", func(n *proc.Node, a proc.Addr[*testpb.Ping]) {
			_ = a.Send(context.Background(), n, &testpb.Ping{N: -1})
		}, "bad message", "init; terminate: bad message"},
		{"stop", func(n *proc.Node, a proc.Addr[*testpb.Ping]) {
			_ = a.Send(context.Background(), n, &testpb.Ping{N: -2})
		}, proc.ReasonNormal, "init; terminate"},
		{"panic", func(n *proc.Node, a proc.Addr[*testpb.Ping]) {
			_ = a.Send(context.Background(), n, &testpb.Ping{N: -3})
		}, "panic: kaboom", "init; terminate: panic: kaboom"},
		{"exit", func(n *proc.Node, a proc.Addr[*testpb.Ping]) { _ = n.Exit(context.Background(), a, "bye") }, "bye", "init; terminate: proc: exit: bye"},
		{"goexit", func(n *proc.Node, a proc.Addr[*testpb.Ping]) {
			_ = a.Send(context.Background(), n, &testpb.Ping{N: -5})
		}, proc.ReasonGoexit, "init; terminate: goexit"},
		{"exit, then goexit", func(n *proc.Node, a proc.Addr[*testpb.Ping]) {
			_ = a.Send(context.Background(), n, &testpb.Ping{N: -6})
			synctest.Wait()
			_ = n.Exit(context.Background(), a, "bye")
		}, "bye", "init; terminate: proc: exit: bye"},
		{"exit, then ctx.Err", func(n *proc.Node, a proc.Addr[*testpb.Ping]) {
			_ = a.Send(context.Background(), n, &testpb.Ping{N: -7})
			synctest.Wait()
			_ = n.Exit(context.Background(), a, "bye")
		}, "bye", "init; terminate: proc: exit: bye"},
		{"exit, then panic", func(n *proc.Node, a proc.Addr[*testpb.Ping]) {
			_ = a.Send(context.Background(), n, &testpb.Ping{N: -8})
			synctest.Wait()
			_ = n.Exit(context.Background(), a, "bye")
		}, "bye", "init; terminate: proc: exit: bye"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := proctest.New(t, "a")
				n := c.Node("a")
				h := &counter{}
				addr, _ := n.Spawn(actor.Run[*testpb.Ping](h))
				downs := watch(t, n, addr)
				tc.act(n, addr)
				if d := within(t, downs); d.Reason != tc.reason {
					t.Fatalf("reason %q", d.Reason)
				}
				if got := h.Log(); got != tc.log {
					t.Fatalf("log: %s", got)
				}
			})
		})
	}
}

// Guards I16.
func TestInitFailureSkipsTerminate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		n := c.Node("a")
		h := &counter{failInit: true}
		addr, _ := n.Spawn(actor.Run[*testpb.Ping](h))
		downs := watch(t, n, addr)
		if d := within(t, downs); d.Reason != "init failed" && d.Reason != proc.ReasonNoProc {
			t.Fatalf("%+v", d)
		}
		time.Sleep(10 * time.Millisecond)
		if got := h.Log(); got != "" {
			t.Fatalf("log: %s", got)
		}
	})
}

func TestDownsAndOptionalInterfaces(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		n := c.Node("a")
		// With a DownHandler, Downs reach it.
		h := &counter{}
		target, _ := n.Spawn[*testpb.Ping](func(p *P) error { _, err := p.Receive(); return err })
		_, _ = n.Spawn(actor.Run[*testpb.Ping](&monitoring{target: target, counter: h}))
		time.Sleep(10 * time.Millisecond)
		_ = n.Exit(t.Context(), target, "gone")
		until(t, "HandleDown gets the Down", func() bool { return strings.Contains(h.Log(), "down gone") })
		// Without a CallHandler, calls are answered with an error.
		seen := make(chan int64, 4)
		pa, _ := n.Spawn(actor.Run[*testpb.Ping](plain{seen: seen}))
		if _, err := pa.Call[*testpb.Pong](t.Context(), n, &testpb.Ping{}); err == nil || !strings.Contains(err.Error(), "does not handle calls") {
			t.Fatalf("got %v", err)
		}
	})
}

// monitoring monitors target in Init and hands Downs to counter.
type monitoring struct {
	target proc.Addr[*testpb.Ping]
	*counter
}

func (m *monitoring) Init(ctx context.Context) error {
	proc.Self(ctx).Monitor(m.target)
	return nil
}

func TestPlainIgnoresDowns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		n := c.Node("a")
		seen := make(chan int64, 4)
		target, _ := n.Spawn[*testpb.Ping](func(p *P) error { _, err := p.Receive(); return err })
		pa, _ := n.Spawn(actor.Run[*testpb.Ping](&monitoringPlain{plain: plain{seen: seen}, target: target}))
		_ = n.Exit(t.Context(), target, "gone")
		time.Sleep(20 * time.Millisecond)
		_ = pa.Send(t.Context(), n, &testpb.Ping{N: 9})
		if got := <-seen; got != 9 {
			t.Fatal(got) // the Down was skipped, the process is alive
		}
	})
}

type monitoringPlain struct {
	plain
	target proc.Addr[*testpb.Ping]
}

func (m *monitoringPlain) Init(ctx context.Context) error {
	proc.Self(ctx).Monitor(m.target)
	return nil
}

// quoter only answers calls.
type quoter struct{ actor.CallsOnly[*testpb.Ping] }

func (quoter) HandleCall(_ context.Context, ping *testpb.Ping) (proto.Message, error) {
	return &testpb.Pong{N: ping.GetN() + 1}, nil
}

// Guards I18.
func TestCallsOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, logs := logged(t)
		addr, err := n.Spawn(actor.Run(quoter{}))
		if err != nil {
			t.Fatal(err)
		}
		// A plain send is dropped with a warning; the actor carries on.
		if err := addr.Send(t.Context(), n, &testpb.Ping{N: 1}); err != nil {
			t.Fatal(err)
		}
		r, err := addr.Call[*testpb.Pong](t.Context(), n, &testpb.Ping{N: 2})
		if err != nil || r.GetN() != 3 {
			t.Fatalf("%v %v", r, err)
		}
		if out := logs.String(); !strings.Contains(out, "dropped a message sent without a call") || !strings.Contains(out, "braid.actor.test.v1.Ping") {
			t.Fatalf("log:\n%s", out)
		}
	})
}

// quoterByValue has a pointer-receiver HandleCall: spawned by value, it
// would answer nothing.
type quoterByValue struct{ actor.CallsOnly[*testpb.Ping] }

func (*quoterByValue) HandleCall(context.Context, *testpb.Ping) (proto.Message, error) {
	return &testpb.Pong{}, nil
}

// Guards I18.
func TestCallsOnlyWithoutHandleCallPanics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		defer func() {
			if r := recover(); r == nil || !strings.Contains(fmt.Sprint(r), "quoterByValue") {
				t.Fatalf("recovered %v", r)
			}
		}()
		_ = actor.Run(quoterByValue{})
	})
}

// adder is to Serve what a contract's handler interface is: the type its
// call and message functions take.
type adder interface {
	add(n int64)
	sum() int64
}

// summer adds up what it is sent. It embeds monitoring for its HandleDown
// and Terminate, and so has a counter's HandleCall and HandleMessage, which
// Serve does not call. Its Init monitors as monitoring's does, and links to
// linked, trapping exits.
type summer struct {
	monitoring
	linked proc.Addr[*testpb.Ping]
	total  int64
}

func (s *summer) Init(ctx context.Context) error {
	p := proc.Self(ctx)
	p.SetTrapExit(true)
	p.Link(s.linked)
	return s.monitoring.Init(ctx)
}

func (s *summer) HandleExited(_ context.Context, e proc.Exited) error {
	s.record("exited " + e.Reason)
	return nil
}

func (s *summer) add(n int64) { s.total += n }
func (s *summer) sum() int64  { return s.total }

func sumCall(a adder, _ context.Context, ping *testpb.Ping) (proto.Message, error) {
	if ping.GetN() == -2 {
		return &testpb.Pong{N: a.sum()}, actor.ErrStop
	}
	return &testpb.Pong{N: a.sum()}, nil
}

func sumMessage(a adder, _ context.Context, ping *testpb.Ping) error {
	a.add(ping.GetN())
	return nil
}

// Serve panics for a nil call or message function, naming which.
// Guards I22.
func TestServeRefusesANilFunction(t *testing.T) {
	for _, tc := range []struct {
		name, says string
		make       func()
	}{
		{"nil call", "*actor_test.summer: call is nil", func() { _ = actor.Serve(adder(&summer{}), nil, sumMessage) }},
		{"nil message", "*actor_test.summer: message is nil", func() { _ = actor.Serve(adder(&summer{}), sumCall, nil) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if r := recover(); r == nil || !strings.Contains(fmt.Sprint(r), tc.says) {
					t.Fatalf("recovered %v", r)
				}
			}()
			tc.make()
		})
	}
}

// Guards I22.
func TestServe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		n := c.Node("a")
		target, _ := n.Spawn[*testpb.Ping](func(p *P) error { _, err := p.Receive(); return err })
		linked, _ := n.Spawn[*testpb.Ping](func(p *P) error { _, err := p.Receive(); return err })
		h := &counter{}
		var a adder = &summer{monitoring: monitoring{target: target, counter: h}, linked: linked}
		addr, err := n.Spawn(actor.Serve(a, sumCall, sumMessage))
		if err != nil {
			t.Fatal(err)
		}
		downs := watch(t, n, addr)
		for _, v := range []int64{1, 2, 3} {
			_ = addr.Send(t.Context(), n, &testpb.Ping{N: v})
		}
		// The functions answer: the counter's HandleCall would say 0, and
		// its HandleMessage would count 3.
		if r, err := addr.Call[*testpb.Pong](t.Context(), n, &testpb.Ping{}); err != nil || r.GetN() != 6 {
			t.Fatalf("call: %v %v", r, err)
		}
		// Init monitored target and linked to linked, trapping exits:
		// HandleDown and HandleExited take what they send.
		_ = n.Exit(t.Context(), target, "gone")
		until(t, "HandleDown gets the Down", func() bool { return strings.Contains(h.Log(), "down gone") })
		_ = n.Exit(t.Context(), linked, "bye")
		until(t, "HandleExited gets the Exited", func() bool { return strings.Contains(h.Log(), "exited bye") })
		// ErrStop from call replies first, then stops normally; Terminate runs.
		if r, err := addr.Call[*testpb.Pong](t.Context(), n, &testpb.Ping{N: -2}); err != nil || r.GetN() != 6 {
			t.Fatalf("stop call: %v %v", r, err)
		}
		if d := within(t, downs); d.Reason != proc.ReasonNormal {
			t.Fatalf("%+v", d)
		}
		if got := h.Log(); got != "down gone; exited bye; terminate" {
			t.Fatalf("log: %s", got)
		}
		if h.count != 0 {
			t.Fatalf("the handler's own HandleMessage ran %d times", h.count)
		}
	})
}
