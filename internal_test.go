package actor

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	"braid.services/proc"
	"braid.services/proc/proctest"
)

// A Down that was already queued when its child was stopped or replaced
// (two children crashing together under one_for_all) is ignored.
// Guards I20.
func TestStaleDownIsIgnored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &supervisor{kids: []*kid{
			{spec: ChildSpec{Name: "stopped"}, ref: proc.Ref{ID: 1}},
			{spec: ChildSpec{Name: "replaced"}, ref: proc.Ref{ID: 3}, state: running},
		}}
		for _, ref := range []proc.Ref{{ID: 1}, {ID: 2}} {
			if err := s.exited(proc.Down{Ref: ref, Reason: "crash"}); err != nil {
				t.Fatal(err)
			}
		}
		if s.kids[1].state != running {
			t.Fatal("a stale Down touched a running child")
		}
	})
}

// A restart whose start fails counts against the intensity, so a child that
// cannot come back ends the supervisor instead of looping.
// Guards I04.
func TestFailedRestartEndsSupervisor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		n := c.Node("a")
		starts := 0
		flaky := ChildSpec{Name: "flaky", start: func(sup *proc.Process[proto.Message], _ string) (proc.PID, proc.Ref, error) {
			starts++
			if starts > 1 {
				return proc.PID{}, proc.Ref{}, errors.New("cannot start")
			}
			a, ref, err := sup.SpawnMonitor[proto.Message](func(p *proc.Process[proto.Message]) error {
				_, err := p.Receive()
				if err != nil {
					return err
				}
				return errors.New("crash")
			})
			return a.PID(), ref, err
		}}
		sup, err := Supervise(n, Spec{MaxRestarts: 2, Children: []ChildSpec{flaky}})
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan proc.Down, 1)
		_, _ = n.Spawn[proto.Message](func(p *proc.Process[proto.Message]) error {
			p.Monitor(sup)
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				if m.Down != nil {
					done <- *m.Down
					return nil
				}
			}
		})
		time.Sleep(10 * time.Millisecond)
		for _, pr := range n.Processes() {
			if pr.Parent == sup {
				_ = proc.AddrOf[proto.Message](pr.PID).Send(t.Context(), n, &emptypb.Empty{})
			}
		}
		select {
		case d := <-done:
			if d.Reason != ReasonMaxRestarts {
				t.Fatalf("supervisor exited with %q", d.Reason)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("supervisor kept going")
		}
		if starts != 3 { // the first start, then two failed restarts within the limit
			t.Fatalf("starts = %d", starts)
		}
	})
}

// A restart that fails partway through its group retries it, and the retry
// brings back every child the first attempt stopped, wherever it stands
// relative to the one that failed, and still leaves down those the restart
// rules keep down: a temporary child, and a transient one that finished.
// Guards I05.
func TestFailedRestartBringsBackTheWholeGroup(t *testing.T) {
	crash := func(p *proc.Process[proto.Message]) error {
		if _, err := p.Receive(); err != nil {
			return err
		}
		return errors.New("crash")
	}
	finish := func(*proc.Process[proto.Message]) error { return nil }
	policies := func(flaky ChildSpec) []ChildSpec {
		return []ChildSpec{
			ChildFunc("first", crash), flaky,
			ChildFunc("temp", crash).WithRestart(Temporary),
			ChildFunc("trans", finish).WithRestart(Transient),
			ChildFunc("transrun", crash).WithRestart(Transient),
			ChildFunc("last", crash),
		}
	}
	cases := []struct {
		name       string
		strategy   Strategy
		children   func(flaky ChildSpec) []ChildSpec
		crash      string
		back, gone []string
	}{
		{"one_for_all/crash_before", OneForAll, func(f ChildSpec) []ChildSpec {
			return []ChildSpec{ChildFunc("first", crash), f, ChildFunc("last", crash)}
		}, "first", []string{"first", "flaky", "last"}, nil},
		{"rest_for_one/crash_before", RestForOne, func(f ChildSpec) []ChildSpec {
			return []ChildSpec{ChildFunc("first", crash), f, ChildFunc("last", crash)}
		}, "first", []string{"first", "flaky", "last"}, nil},
		{"one_for_all/crash_after", OneForAll, func(f ChildSpec) []ChildSpec {
			return []ChildSpec{f, ChildFunc("mid", crash), ChildFunc("crasher", crash)}
		}, "crasher", []string{"flaky", "mid", "crasher"}, nil},
		{"one_for_all/policies", OneForAll, policies, "first", []string{"first", "flaky", "transrun", "last"}, []string{"temp", "trans"}},
		{"rest_for_one/policies", RestForOne, policies, "first", []string{"first", "flaky", "transrun", "last"}, []string{"temp", "trans"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				n := proctest.New(t, "a").Node("a")
				flaky := ChildFunc("flaky", crash)
				start, starts := flaky.start, 0
				flaky.start = func(sup *proc.Process[proto.Message], name string) (proc.PID, proc.Ref, error) {
					if starts++; starts == 2 {
						return proc.PID{}, proc.Ref{}, errors.New("cannot start, once")
					}
					return start(sup, name)
				}
				if _, err := Supervise(n, Spec{Strategy: tc.strategy, MaxRestarts: 5, Children: tc.children(flaky)}); err != nil {
					t.Fatal(err)
				}
				eventually := func(what string, cond func() bool) {
					t.Helper()
					for deadline := time.Now().Add(5 * time.Second); !cond(); time.Sleep(5 * time.Millisecond) {
						if time.Now().After(deadline) {
							t.Fatal(what)
						}
					}
				}
				eventually("trans did not finish", func() bool { _, ok := n.Whereis("trans"); return !ok })
				before := map[string]proc.PID{}
				for _, name := range tc.back {
					pid, ok := n.Whereis(name)
					if !ok {
						t.Fatalf("%s is not running", name)
					}
					before[name] = pid
				}
				if err := proc.AddrOf[proto.Message](before[tc.crash]).Send(t.Context(), n, &emptypb.Empty{}); err != nil {
					t.Fatal(err)
				}
				for _, name := range tc.back {
					eventually(name+" never came back", func() bool { pid, ok := n.Whereis(name); return ok && pid != before[name] })
				}
				for _, name := range tc.gone {
					if _, ok := n.Whereis(name); ok {
						t.Fatalf("%s came back", name)
					}
				}
			})
		})
	}
}

// A StartChild for the name of a child that has exited, but whose Down the
// supervisor has yet to handle, finds the name free, and the child still
// running as far as the supervisor knows: it waits for the Down. The child
// has then been restarted, and is the answer, or forgotten, and the spec
// starts.
// Guards I10.
func TestStartChildWaitsForTheDownOfItsName(t *testing.T) {
	for _, crash := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			n := proctest.New(t, "a").Node("a")
			sup, err := Supervise(n, Spec{})
			if err != nil {
				t.Fatal(err)
			}
			room := ChildFunc("room", func(p *proc.Process[proto.Message]) error {
				_, err := p.Receive()
				if err == nil && crash {
					err = errors.New("crash")
				}
				return err
			}).WithRestart(Transient)
			first, err := StartChild(t.Context(), n, sup, room)
			if err != nil {
				t.Fatal(err)
			}

			// The supervisor is busy starting a child, while a StartChild of
			// room waits behind it, and room exits.
			gate := make(chan struct{})
			slow := ChildSpec{start: func(sup *proc.Process[proto.Message], _ string) (proc.PID, proc.Ref, error) {
				<-gate
				a, ref, err := sup.SpawnMonitor[proto.Message](func(p *proc.Process[proto.Message]) error {
					_, err := p.Receive()
					return err
				})
				return a.PID(), ref, err
			}}
			go func() { _, _ = StartChild(t.Context(), n, sup, slow) }()
			synctest.Wait()
			type answer struct {
				pid proc.PID
				err error
			}
			answered := make(chan answer, 1)
			go func() {
				pid, err := StartChild(t.Context(), n, sup, room)
				answered <- answer{pid, err}
			}()
			synctest.Wait()
			_ = proc.AddrOf[proto.Message](first).Send(t.Context(), n, &emptypb.Empty{})
			synctest.Wait()
			if _, ok := n.Whereis("room"); ok {
				t.Fatal("room still holds its name")
			}
			close(gate)

			a := <-answered
			now, ok := n.Whereis("room")
			switch {
			case !ok || a.pid != now || a.pid == first:
				t.Fatalf("crash %v: StartChild answered %v; room is %v", crash, a.pid, now)
			case crash && !errors.Is(a.err, ErrAlreadyStarted):
				t.Fatalf("a restarted room: %v", a.err)
			case !crash && a.err != nil:
				t.Fatalf("a room that ended: %v", a.err)
			}
		})
	}
}

// A Children that reaches the supervisor after a child has exited, but
// before its Down, is answered once the Down is handled: it lists the
// child restarted.
// Guards I25.
func TestChildrenWaitsForTheDownOfAGoneChild(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		room := ChildFunc("room", func(p *proc.Process[proto.Message]) error {
			if _, err := p.Receive(); err != nil {
				return err
			}
			return errors.New("crash")
		})
		sup, err := Supervise(n, Spec{Children: []ChildSpec{room}})
		if err != nil {
			t.Fatal(err)
		}
		first, _ := n.Whereis("room")

		// The supervisor is busy starting a child, while a Children waits
		// behind it, and room exits.
		gate := make(chan struct{})
		slow := ChildSpec{start: func(sup *proc.Process[proto.Message], _ string) (proc.PID, proc.Ref, error) {
			<-gate
			a, ref, err := sup.SpawnMonitor[proto.Message](func(p *proc.Process[proto.Message]) error {
				_, err := p.Receive()
				return err
			})
			return a.PID(), ref, err
		}}
		go func() { _, _ = StartChild(t.Context(), n, sup, slow) }()
		synctest.Wait()
		const calls = 2 // each held is answered, not only the first
		answered := make(chan []ChildInfo, calls)
		for range calls {
			go func() {
				kids, _ := Children(t.Context(), n, sup)
				answered <- kids
			}()
		}
		synctest.Wait()
		_ = proc.AddrOf[proto.Message](first).Send(t.Context(), n, &emptypb.Empty{})
		synctest.Wait()
		close(gate)

		for range calls {
			kids := <-answered
			if len(kids) == 0 || kids[0].PID.IsZero() || kids[0].PID == first {
				t.Fatalf("room was %v; Children answered %+v", first, kids)
			}
		}
	})
}

// workerCall records the occupied places at each attempt, before proc drops duplicates.
type workerCall struct {
	w        *Workers
	occupied []int
}

func (*workerCall) context(parent context.Context) (context.Context, context.CancelFunc) {
	return context.WithCancel(parent)
}

func (c *workerCall) reply(proto.Message, error) error {
	c.occupied = append(c.occupied, len(c.w.slots))
	return nil
}

// Guards I19.
func TestWorkerReleasesBeforeItsOnlyReply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		c := &workerCall{w: NewWorkers(1)}
		started := make(chan error, 1)
		_, err := n.Spawn(func(p *proc.Process[proto.Message]) error {
			ctx := context.WithValue(p.Context(), callKey{}, c)
			started <- c.w.ReplyLater(ctx, func(context.Context) (*emptypb.Empty, error) {
				return &emptypb.Empty{}, nil
			})
			<-p.Context().Done()
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := <-started; !errors.Is(err, ErrNoReply) {
			t.Fatal(err)
		}
		synctest.Wait()
		if !slices.Equal(c.occupied, []int{0}) {
			t.Fatalf("occupied at each reply: %v, want [0]", c.occupied)
		}
	})
}

// A caller on the supervisor's node hears ErrBusy for a call refused, not
// ErrNoProc, though the supervisor ends right after.
// Guards I09.
func TestALocalRefusalComesBeforeTheSupervisorsEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		for range 100 {
			sup, err := n.Spawn(func(p *proc.Process[proto.Message]) error {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				(&supervisor{p: p}).refuse(m)
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := sup.Call[proto.Message](t.Context(), n, &emptypb.Empty{}); !errors.Is(err, ErrBusy) {
				t.Fatalf("a refused call got %v, want ErrBusy", err)
			}
		}
	})
}

func receiveOnce(p *proc.Process[proto.Message]) error {
	_, err := p.Receive()
	return err
}

// What a supervisor takes from its mailbox while it waits for a child is
// handled after the wait, each once.
// Guards I09.
func TestWhatIsSavedIsHandledOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		quick := ChildFunc("quick", func(p *proc.Process[proto.Message]) error {
			<-p.Context().Done()
			time.Sleep(60 * time.Millisecond)
			return nil
		})
		sup, err := Supervise(n, Spec{Children: []ChildSpec{quick}})
		if err != nil {
			t.Fatal(err)
		}
		pid, _ := n.Whereis("quick")
		done := make(chan error, 4)
		go func() { done <- StopChild(t.Context(), n, sup, pid) }()
		synctest.Wait()
		for range 3 {
			go func() {
				_, err := StartChild(t.Context(), n, sup, ChildFunc("", receiveOnce))
				done <- err
			}()
		}
		for range 4 {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
		kids, err := Children(t.Context(), n, sup)
		if err != nil || len(kids) != 3 {
			t.Fatalf("3 starts left %d children, %v", len(kids), err)
		}
	})
}

// A StartChild held for a Down starts one child: the exit of that child does
// not start it again.
// Guards I10.
func TestAHeldStartIsAnsweredOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		sup, err := Supervise(n, Spec{})
		if err != nil {
			t.Fatal(err)
		}
		room := ChildFunc("room", receiveOnce).WithRestart(Transient)
		first, err := StartChild(t.Context(), n, sup, room)
		if err != nil {
			t.Fatal(err)
		}
		gate := make(chan struct{})
		slow := ChildSpec{start: func(sup *proc.Process[proto.Message], _ string) (proc.PID, proc.Ref, error) {
			<-gate
			a, ref, err := sup.SpawnMonitor[proto.Message](receiveOnce)
			return a.PID(), ref, err
		}}
		go func() { _, _ = StartChild(t.Context(), n, sup, slow) }()
		synctest.Wait()
		second := make(chan proc.PID, 1)
		go func() {
			pid, err := StartChild(t.Context(), n, sup, room)
			if err != nil {
				t.Error(err)
			}
			second <- pid
		}()
		synctest.Wait()
		_ = proc.AddrOf[proto.Message](first).Send(t.Context(), n, &emptypb.Empty{})
		synctest.Wait()
		close(gate)
		_ = proc.AddrOf[proto.Message](<-second).Send(t.Context(), n, &emptypb.Empty{})
		synctest.Wait()
		if pid, ok := n.Whereis("room"); ok {
			t.Fatalf("room ended for good, and runs again as %v", pid)
		}
	})
}
