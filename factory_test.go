package actor_test

import (
	"errors"
	"strings"
	"testing"
	"testing/synctest"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"braid.services/actor"
	"braid.services/actor/internal/testpb"
	actorv1 "braid.services/actor/proto/braid/actor/v1"
	"braid.services/proc"
	"braid.services/proc/proctest"
)

// errFull is the factory's refusal of a Reserve for "full": the caller
// tries elsewhere.
var errFull = errors.New("full")

// factories are those of the supervisor on b in these tests: "worker" starts
// a temporary worker named after the Reserve's id, or refuses "full"; "early"
// starts one that exits at once; "tree" starts a supervisor.
var factories = map[string]actor.Factory{
	"worker": actor.ChildFactory(func(r *testpb.Reserve) (actor.ChildSpec, error) {
		if r.GetId() == "full" {
			return actor.ChildSpec{}, errFull
		}
		return actor.ChildFunc(r.GetId(), worker).WithRestart(actor.Temporary), nil
	}),
	"early": actor.ChildFactory(func(*testpb.Reserve) (actor.ChildSpec, error) {
		return actor.ChildFunc("", func(*P) error { return errors.New("bad codec") }).WithRestart(actor.Temporary), nil
	}),
	"tree": actor.ChildFactory(func(r *testpb.Reserve) (actor.ChildSpec, error) {
		return actor.ChildSupervisor(r.GetId(), actor.Spec{Children: []actor.ChildSpec{actor.ChildFunc("", worker)}}).WithRestart(actor.Temporary), nil
	}),
}

// placing is a cluster of a and b with a supervisor of factories on b, and
// a process on a that asks it for children, whose mailbox the returned
// channel has.
func placing(t *testing.T) (*proctest.Cluster, proc.PID, *proc.Process[proto.Message], <-chan proc.Msg[proto.Message]) {
	t.Helper()
	c := proctest.New(t, "a", "b")
	sup, err := actor.Supervise(c.Node("b"), actor.Spec{Factories: factories})
	if err != nil {
		t.Fatal(err)
	}
	ch := make(chan proc.Msg[proto.Message], 16)
	ready := make(chan *proc.Process[proto.Message], 1)
	_, err = c.Node("a").Spawn[proto.Message](func(p *proc.Process[proto.Message]) error {
		ready <- p
		for {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			ch <- m
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	return c, sup, <-ready, ch
}

// downOf takes the next message from ch, which must be the Down of ref, for
// pid, with reason.
func downOf(t *testing.T, ch <-chan proc.Msg[proto.Message], ref proc.Ref, pid proc.PID, reason string) {
	t.Helper()
	if m := within(t, ch); m.Down == nil || m.Down.Ref != ref || m.Down.PID != pid || m.Down.Reason != reason {
		t.Fatalf("got %+v, want the Down of %v with %q", m.Down, pid, reason)
	}
}

// A process on another node asks a supervisor for a child by a factory's
// name, and monitors the PID it is answered with: the child is the
// supervisor's, and the caller hears of its exit. StartChildFrom itself
// watches nothing.
// Guards I15.
func TestStartChildFrom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, sup, p, got := placing(t)
		b := c.Node("b")
		pid, err := actor.StartChildFrom(t.Context(), p, sup, "worker", &testpb.Reserve{Id: "w1"})
		if err != nil || pid != pidOf(t, b, "w1") {
			t.Fatalf("%v, %v", pid, err)
		}
		ref := p.Monitor(pid)
		synctest.Wait() // the monitor reaches b
		if kids, err := actor.Children(t.Context(), p, sup); err != nil || len(kids) != 1 || kids[0].PID != pid || kids[0].Restart != actor.Temporary {
			t.Fatalf("children %+v, %v", kids, err)
		}
		if got := children(t, b, sup); got["w1"] == "" {
			t.Fatalf("inspect %v", got)
		}
		if insp, _ := b.Inspect(t.Context(), sup); insp["factories"] != "early tree worker" {
			t.Fatalf("inspect %v", insp)
		}
		send(t, b, "w1", -1)
		downOf(t, got, ref, pid, "crash")

		// Unmonitored, its exit sends nothing.
		pid, err = actor.StartChildFrom(t.Context(), p, sup, "worker", &testpb.Reserve{Id: "w2"})
		if err != nil {
			t.Fatalf("%v, %v", pid, err)
		}
		send(t, b, "w2", -1)
		synctest.Wait()
		if len(got) != 0 {
			t.Fatalf("a Down unasked for: %+v", <-got)
		}
	})
}

// A child that exits at once has started: StartChildFrom returns it, and a
// monitor of it gets its Down, with noproc when the child had exited before
// the monitor reached it (D7), as it all but always has.
// Guards I15.
func TestStartChildFromOfAChildThatExitsAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, sup, p, got := placing(t)
		pid, err := actor.StartChildFrom(t.Context(), p, sup, "early", &testpb.Reserve{})
		if err != nil {
			t.Fatal(err)
		}
		ref := p.Monitor(pid)
		if m := within(t, got); m.Down == nil || m.Down.Ref != ref || m.Down.PID != pid || m.Down.Reason != proc.ReasonNoProc && m.Down.Reason != "bad codec" {
			t.Fatalf("got %+v, want the Down of %v", m.Down, pid)
		}
	})
}

// What a factory refuses with is StartChildFrom's error, as the factory
// returned it; so is the lack of a factory of the name, or an argument it
// does not take. None starts a child.
// Guards I15.
func TestStartChildFromRefusals(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, sup, p, _ := placing(t)
		for _, tc := range []struct {
			factory string
			arg     proto.Message
			want    error
		}{
			{"worker", &testpb.Reserve{Id: "full"}, errFull},
			{"nope", &testpb.Reserve{}, actor.ErrNoFactory},
			{"worker", &testpb.Ping{}, nil},
			{"worker", nil, nil},
		} {
			pid, err := actor.StartChildFrom(t.Context(), p, sup, tc.factory, tc.arg)
			if err == nil || tc.want != nil && !errors.Is(err, tc.want) || pid != (proc.PID{}) {
				t.Fatalf("%s(%v): %v, %v", tc.factory, tc.arg, pid, err)
			}
		}
		// No argument is refused before the call.
		if _, err := actor.StartChildFrom(t.Context(), p, sup, "worker", nil); err == nil {
			t.Fatal("no argument")
		} else if _, remote := errors.AsType[*proc.RemoteError](err); remote {
			t.Fatalf("no argument refused by the supervisor: %v", err)
		}
		// An argument of a type the supervisor's node does not know.
		unknown := &actorv1.Control{Op: &actorv1.Control_StartFrom{StartFrom: &actorv1.StartFrom{Factory: "worker", Arg: &anypb.Any{TypeUrl: "type.googleapis.com/no.Such"}}}}
		if _, err := proc.AddrOf[proto.Message](sup).Call[*actorv1.Started](t.Context(), c.Node("a"), unknown); err == nil || !strings.Contains(err.Error(), "no.Such") {
			t.Fatalf("an unknown argument: %v", err)
		}
		if kids, err := actor.Children(t.Context(), p, sup); err != nil || len(kids) != 0 {
			t.Fatalf("children %+v, %v", kids, err)
		}
	})
}

// A named child that runs is not started again: its PID comes back with
// ErrAlreadyStarted, so a caller whose first answer was lost finds it
// again.
// Guards I10.
func TestStartChildFromOfARunningName(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, sup, p, _ := placing(t)
		first, err := actor.StartChildFrom(t.Context(), p, sup, "worker", &testpb.Reserve{Id: "w"})
		if err != nil || first != pidOf(t, c.Node("b"), "w") {
			t.Fatalf("%v, %v", first, err)
		}
		pid, err := actor.StartChildFrom(t.Context(), p, sup, "worker", &testpb.Reserve{Id: "w"})
		if !errors.Is(err, actor.ErrAlreadyStarted) || pid != first {
			t.Fatalf("%v, %v", pid, err)
		}
	})
}

// A factory can build a supervisor, whose PID is answered as a worker's is.
// Guards I15.
func TestStartChildFromOfASupervisor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, sup, p, got := placing(t)
		pid, err := actor.StartChildFrom(t.Context(), p, sup, "tree", &testpb.Reserve{Id: "t"})
		if err != nil {
			t.Fatal(err)
		}
		ref := p.Monitor(pid)
		synctest.Wait() // the monitor reaches b
		if kids, err := actor.Children(t.Context(), p, pid); err != nil || len(kids) != 1 {
			t.Fatalf("%+v, %v", kids, err)
		}
		_ = c.Node("b").Exit(t.Context(), pid, "gone")
		downOf(t, got, ref, pid, "gone")
	})
}

// A factory is named, and built with ChildFactory.
// Guards I14.
func TestFactoryValidation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		for _, f := range []map[string]actor.Factory{
			{"": factories["worker"]},
			{"raw": {}},
		} {
			if _, err := actor.Supervise(n, actor.Spec{Factories: f}); err == nil {
				t.Errorf("accepted %v", f)
			}
		}
	})
}
