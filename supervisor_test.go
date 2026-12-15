package actor_test

import (
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"braid.services/actor"
	"braid.services/actor/internal/testpb"
	"braid.services/proc"
	"braid.services/proc/proctest"
)

// settle lets everything the test started run until it waits, then 50ms of
// the bubble's time pass, for a supervisor's timers. In a synctest bubble
// that is exact, and takes no time: every test here runs in one.
func settle() { time.Sleep(50 * time.Millisecond) }

// Guards I01.
func TestStrategies(t *testing.T) {
	names := []string{"w1", "w2", "w3"}
	children := func() []actor.ChildSpec {
		var out []actor.ChildSpec
		for _, name := range names {
			out = append(out, actor.ChildFunc(name, worker))
		}
		return out
	}
	cases := []struct {
		strategy actor.Strategy
		changed  []bool // after w2 crashes
	}{
		{actor.OneForOne, []bool{false, true, false}},
		{actor.OneForAll, []bool{true, true, true}},
		{actor.RestForOne, []bool{false, true, true}},
	}
	for _, tc := range cases {
		t.Run(tc.strategy.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := proctest.New(t, "a")
				n := c.Node("a")
				sup, err := actor.Supervise(n, actor.Spec{Strategy: tc.strategy, Children: children()})
				if err != nil {
					t.Fatal(err)
				}
				before := map[string]proc.PID{}
				for _, name := range names {
					before[name] = pidOf(t, n, name)
				}
				send(t, n, "w2", -1)
				restarted(t, n, "w2", before["w2"])
				settle()
				for i, name := range names {
					now := pidOf(t, n, name)
					if (now != before[name]) != tc.changed[i] {
						t.Errorf("%s: restarted=%v, want %v", name, now != before[name], tc.changed[i])
					}
				}
				info, _ := n.Process(pidOf(t, n, "w2"))
				if info.Parent != sup {
					t.Fatalf("parent %v, want %v", info.Parent, sup)
				}
				insp, err := n.Inspect(t.Context(), sup)
				_, factories := insp["factories"]
				if err != nil || insp["strategy"] != tc.strategy.String() || !strings.Contains(insp["child.w2"], "restarts=1") || !strings.HasPrefix(insp["restarts"], "1/3") || factories {
					t.Fatalf("inspect %v %v", insp, err)
				}
			})
		})
	}
}

// spawnLog records the names of the processes spawned, in order: OnSpawn
// runs on the spawning goroutine.
type spawnLog struct {
	names chan string
}

func (l spawnLog) OnSpawn(info proc.Info) {
	if info.Name != "" {
		l.names <- info.Name
	}
}

// Children start in order and stop in the reverse order: all of them when
// the supervisor ends, and those a group restart stops, the child that
// crashed aside, which it then starts again in order.
// Guards I02.
func TestChildrenStartInOrderAndStopInReverse(t *testing.T) {
	// start supervises w1, w2 and w3, which say on stopped when they are
	// told to exit; spawned has what the node spawned.
	start := func(t *testing.T, strategy actor.Strategy) (n *proc.Node, sup proc.PID, spawned, stopped <-chan string) {
		log := spawnLog{names: make(chan string, 16)}
		n = proctest.NewWith(t, []proctest.Option{proctest.WithHooks(proc.Hooks{OnSpawn: log.OnSpawn})}, "a").Node("a")
		stops := make(chan string, 16)
		var kids []actor.ChildSpec
		for _, name := range []string{"w1", "w2", "w3"} {
			kids = append(kids, actor.ChildFunc(name, func(p *P) error {
				err := worker(p)
				if p.Context().Err() != nil {
					stops <- name
				}
				return err
			}))
		}
		sup, err := actor.Supervise(n, actor.Spec{Strategy: strategy, Children: kids})
		if err != nil {
			t.Fatal(err)
		}
		return n, sup, log.names, stops
	}
	order := func(t *testing.T, what string, ch <-chan string, want ...string) {
		t.Helper()
		var got []string
		for range want {
			got = append(got, within(t, ch))
		}
		if !slices.Equal(got, want) {
			t.Fatalf("%s %v, want %v", what, got, want)
		}
	}
	t.Run("end", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			n, sup, spawned, stopped := start(t, actor.OneForOne)
			order(t, "started", spawned, "w1", "w2", "w3")
			_ = n.Exit(t.Context(), sup, "killed")
			order(t, "stopped", stopped, "w3", "w2", "w1")
		})
	})
	t.Run("one_for_all", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			n, _, spawned, stopped := start(t, actor.OneForAll)
			order(t, "started", spawned, "w1", "w2", "w3")
			send(t, n, "w1", -1)
			order(t, "stopped", stopped, "w3", "w2")
			order(t, "restarted", spawned, "w1", "w2", "w3")
		})
	})
}

// A child is monitored from before it runs, so one that ends at once is
// seen ending with its own reason, never noproc: a transient child that
// returns at once is not restarted.
// Guards I06.
func TestAChildIsWatchedFromBeforeItRuns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		var starts atomic.Int32
		sup, err := actor.Supervise(n, actor.Spec{Children: []actor.ChildSpec{
			actor.ChildFunc("once", func(*P) error {
				starts.Add(1)
				return nil
			}).WithRestart(actor.Transient),
		}})
		if err != nil {
			t.Fatal(err)
		}
		settle()
		if _, alive := n.Process(sup); !alive || starts.Load() != 1 {
			t.Fatalf("started %d times; the supervisor alive: %v", starts.Load(), alive)
		}
	})
}

// Permanent children are always restarted, transient ones only after an
// abnormal exit, temporary ones never.
// Guards I03.
func TestRestartPolicies(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		n := c.Node("a")
		_, err := actor.Supervise(n, actor.Spec{Strategy: actor.OneForOne, Children: []actor.ChildSpec{
			actor.ChildFunc("perm", worker),
			actor.ChildFunc("trans", worker).WithRestart(actor.Transient),
			actor.ChildFunc("trans2", worker).WithRestart(actor.Transient),
			actor.ChildFunc("temp", worker).WithRestart(actor.Temporary),
		}})
		if err != nil {
			t.Fatal(err)
		}
		// A permanent child comes back even after a normal exit.
		old := pidOf(t, n, "perm")
		send(t, n, "perm", 0)
		restarted(t, n, "perm", old)
		// A transient child comes back after a crash, not after a normal exit.
		old = pidOf(t, n, "trans")
		send(t, n, "trans", -1)
		restarted(t, n, "trans", old)
		send(t, n, "trans", 0)
		settle()
		if _, ok := n.Whereis("trans"); ok {
			t.Fatal("transient child restarted after a normal exit")
		}
		// Nor after one with reason shutdown, which another process may give.
		_ = n.Exit(t.Context(), pidOf(t, n, "trans2"), proc.ReasonShutdown)
		settle()
		if _, ok := n.Whereis("trans2"); ok {
			t.Fatal("transient child restarted after a shutdown")
		}
		// A temporary child never comes back.
		send(t, n, "temp", -1)
		settle()
		if _, ok := n.Whereis("temp"); ok {
			t.Fatal("temporary child restarted")
		}
	})
}

// Guards I05.
func TestOneForAllKeepsFinishedChildrenFinished(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		n := c.Node("a")
		_, err := actor.Supervise(n, actor.Spec{Strategy: actor.OneForAll, Children: []actor.ChildSpec{
			actor.ChildFunc("done", worker).WithRestart(actor.Transient),
			actor.ChildFunc("temp", worker).WithRestart(actor.Temporary),
			actor.ChildFunc("main", worker),
		}})
		if err != nil {
			t.Fatal(err)
		}
		send(t, n, "done", 0) // finishes normally: stays finished
		settle()
		old := pidOf(t, n, "main")
		send(t, n, "main", -1)
		restarted(t, n, "main", old)
		settle()
		if _, ok := n.Whereis("done"); ok {
			t.Fatal("a finished transient child was brought back by a sibling's crash")
		}
		if _, ok := n.Whereis("temp"); ok {
			t.Fatal("a temporary child was restarted with the group")
		}
	})
}

// Guards I04.
func TestIntensityAndEscalation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		n := c.Node("a")
		// The inner supervisor gives up after one restart; the outer restarts it.
		outer, err := actor.Supervise(n, actor.Spec{Children: []actor.ChildSpec{
			actor.ChildSupervisor("inner", actor.Spec{MaxRestarts: 1, Within: time.Minute, Children: []actor.ChildSpec{
				actor.ChildFunc("leaf", worker),
			}}),
		}})
		if err != nil {
			t.Fatal(err)
		}
		inner := pidOf(t, n, "inner")
		innerDowns := watch(t, n, inner)
		leaf := pidOf(t, n, "leaf")
		send(t, n, "leaf", -1)
		leaf = restarted(t, n, "leaf", leaf) // first restart: allowed
		send(t, n, "leaf", -1)               // second: over the limit
		if d := within(t, innerDowns); d.Reason != actor.ReasonMaxRestarts {
			t.Fatalf("inner exited with %q", d.Reason)
		}
		// The outer supervisor restarted the inner one, which started a new leaf.
		restarted(t, n, "inner", inner)
		restarted(t, n, "leaf", leaf)
		insp, _ := n.Inspect(t.Context(), outer)
		if !strings.Contains(insp["child.inner"], "restarts=1") {
			t.Fatalf("%v", insp)
		}
	})
}

// The restart intensity is a sliding window, open at its far end: with two
// restarts allowed in 5s, crashes 2.5s apart make the third exactly 5s after
// the first, which has left the window, while a burst of crashes makes three
// within 5s, and the supervisor gives up.
// Guards I04.
func TestIntensityWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		n := c.Node("a")
		crash := make(chan struct{})
		sup, err := actor.Supervise(n, actor.Spec{MaxRestarts: 2, Within: 5 * time.Second, Children: []actor.ChildSpec{
			actor.ChildFunc("w", func(*P) error { <-crash; return errors.New("crash") }),
		}})
		if err != nil {
			t.Fatal(err)
		}
		downs := watch(t, n, sup)
		// Two restarts 2.5s apart, then a third exactly Within after the
		// first, which has left the window.
		for range 4 {
			crash <- struct{}{}
			synctest.Wait()
			time.Sleep(2500 * time.Millisecond)
		}
		if _, alive := n.Process(sup); !alive {
			t.Fatal("the supervisor gave up on crashes 2.5s apart")
		}
		for range 3 {
			select {
			case crash <- struct{}{}: // none once the supervisor gave up
				synctest.Wait()
			default:
			}
		}
		if d := within(t, downs); d.Reason != actor.ReasonMaxRestarts {
			t.Fatalf("%+v", d)
		}
	})
}

// Guards I04.
func TestNoRestartsAllowed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		n := c.Node("a")
		sup, err := actor.Supervise(n, actor.Spec{MaxRestarts: -1, Children: []actor.ChildSpec{actor.ChildFunc("w", worker)}})
		if err != nil {
			t.Fatal(err)
		}
		downs := watch(t, n, sup)
		send(t, n, "w", -1)
		if d := within(t, downs); d.Reason != actor.ReasonMaxRestarts {
			t.Fatalf("%+v", d)
		}
	})
}

// Guards I07.
func TestSupervisorExitStopsChildren(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		n := c.Node("a")
		sup, err := actor.Supervise(n, actor.Spec{Children: []actor.ChildSpec{
			actor.ChildFunc("w1", worker), actor.ChildFunc("w2", worker),
		}}, proc.WithName("sup"))
		if err != nil {
			t.Fatal(err)
		}
		w1 := watch(t, n, pidOf(t, n, "w1"))
		w2 := watch(t, n, pidOf(t, n, "w2"))
		// A call other than StartChild or StopChild is refused; other
		// messages are ignored.
		if _, err := proc.AddrOf[proto.Message](sup).Call[*testpb.Pong](t.Context(), n, &testpb.Ping{}); err == nil {
			t.Fatal("a supervisor answered a Ping")
		}
		_ = proc.AddrOf[proto.Message](sup).Send(t.Context(), n, &testpb.Ping{})
		_ = n.Exit(t.Context(), proc.Name{Node: "a", Name: "sup"}, "killed")
		for _, ch := range []<-chan proc.Down{w1, w2} {
			if d := within(t, ch); d.Reason != proc.ReasonShutdown {
				t.Fatalf("child exited with %q", d.Reason)
			}
		}
	})
}

func TestChildIgnoringExit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		n := c.Node("a")
		release := make(chan struct{})
		defer close(release)
		stubborn := func(p *P) error {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			if m.Body.GetN() == 5 {
				<-release // never looks at Exit
			}
			return nil
		}
		_, err := actor.Supervise(n, actor.Spec{Strategy: actor.OneForAll, Shutdown: 30 * time.Millisecond, Children: []actor.ChildSpec{
			actor.ChildFunc("stubborn", stubborn).WithRestart(actor.Temporary),
			actor.ChildFunc("w", worker),
		}})
		if err != nil {
			t.Fatal(err)
		}
		send(t, n, "stubborn", 5)
		settle()
		old := pidOf(t, n, "w")
		start := time.Now()
		send(t, n, "w", -1)
		restarted(t, n, "w", old)
		if time.Since(start) < 30*time.Millisecond {
			t.Fatal("did not wait for the stubborn child")
		}
	})
}

// Guards I07.
func TestStartFailures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		n := c.Node("a")
		// A name already taken: Supervise fails and stops what it started.
		_, _ = n.Spawn(worker, proc.WithName("taken"))
		_, err := actor.Supervise(n, actor.Spec{Children: []actor.ChildSpec{
			actor.ChildFunc("first", draining(time.Second)), actor.ChildFunc("taken", worker),
		}}, proc.WithName("super"))
		if err == nil || !strings.Contains(err.Error(), `start child 1, "taken"`) {
			t.Fatalf("got %v", err)
		}
		for _, name := range []string{"first", "super"} {
			if _, err := n.Spawn(worker, proc.WithName(name)); err != nil {
				t.Fatalf("reusing %q after failed startup: %v", name, err)
			}
		}
		// A nested supervisor that cannot start fails its parent's start too.
		_, err = actor.Supervise(n, actor.Spec{Children: []actor.ChildSpec{
			actor.ChildSupervisor("inner", actor.Spec{Children: []actor.ChildSpec{actor.ChildFunc("taken", worker)}}),
		}})
		if err == nil {
			t.Fatal("nested start failure not reported")
		}
		if _, err := n.Spawn(worker, proc.WithName("inner")); err != nil {
			t.Fatalf("reusing a failed subtree's name: %v", err)
		}
	})
}

// Guards I14.
func TestChildSupervisorKeepsTheValidatedSpec(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		spec := actor.Spec{Children: []actor.ChildSpec{actor.ChildFunc("leaf", worker)}, Factories: map[string]actor.Factory{}}
		child := actor.ChildSupervisor("branch", spec)
		spec.Children[0] = actor.ChildSpec{}
		spec.Factories["bad"] = actor.Factory{}
		if _, err := actor.Supervise(n, actor.Spec{Children: []actor.ChildSpec{child}}); err != nil {
			t.Fatal(err)
		}
		pidOf(t, n, "leaf")
	})
}

// A spec is checked whole before any child starts: a refused one starts
// nothing.
// Guards I14.
func TestSpecValidation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		n := c.Node("a")
		var started atomic.Int32
		x := actor.ChildFunc("x", func(p *P) error {
			started.Add(1)
			return worker(p)
		})
		for _, spec := range []actor.Spec{
			{Children: []actor.ChildSpec{x, {Name: "raw"}}},
			{Children: []actor.ChildSpec{x, actor.ChildInstance[*testpb.Ping]("nil", nil)}},
			{Children: []actor.ChildSpec{x, x}},
			{Children: []actor.ChildSpec{x, actor.ChildSupervisor("bad", actor.Spec{Strategy: 3})}},
			{Children: []actor.ChildSpec{x, actor.ChildSupervisor("bad", actor.Spec{Children: []actor.ChildSpec{x}})}},
			{Within: -time.Second},
			{Strategy: 3},
			{AutoShutdown: 3},
			{Children: []actor.ChildSpec{x.WithRestart(3)}},
			{Children: []actor.ChildSpec{x.WithShutdown(-5)}},
			{Shutdown: -5},
			{AutoShutdown: actor.AnySignificant, Children: []actor.ChildSpec{x.WithSignificant(true)}},
			{Children: []actor.ChildSpec{x.WithRestart(actor.Transient).WithSignificant(true)}},
		} {
			if _, err := actor.Supervise(n, spec); err == nil {
				t.Errorf("accepted %+v", spec)
			}
		}
		synctest.Wait()
		if started.Load() != 0 {
			t.Fatalf("%d children of refused specs started", started.Load())
		}
		if _, err := actor.Supervise(n, actor.Spec{Children: []actor.ChildSpec{actor.ChildFunc("", worker).WithRestart(3)}}); err == nil || !strings.Contains(err.Error(), "an anonymous child") {
			t.Fatalf("an anonymous child refused with %v", err)
		}
		if _, err := actor.Supervise(n, actor.Spec{Shutdown: actor.Infinity, Children: []actor.ChildSpec{x.WithShutdown(actor.Infinity)}}); err != nil {
			t.Fatalf("Infinity refused: %v", err)
		}
		if s := actor.Strategy(3).String() + actor.Restart(3).String() + actor.AutoShutdown(3).String(); s != "Strategy(3)Restart(3)AutoShutdown(3)" {
			t.Fatal(s)
		}
		c.Stop("a")
		if _, err := actor.Supervise(n, actor.Spec{}); err == nil {
			t.Fatal("started on a stopped node")
		}
	})
}

// A ChildSpec's Name is read when the child starts: a copy renamed after it
// was built, a factory's of a template say, is registered under its new
// name, at a restart too, and one renamed to "" registers nothing. So does
// a child whose options hold a proc.WithName of another name.
// Guards I21.
func TestARenamedSpecRegistersItsNewName(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		w, s := actor.ChildFunc("w", worker), actor.ChildSupervisor("s", actor.Spec{})
		renamed, anon, inner := w, w, s
		renamed.Name, anon.Name, inner.Name = "renamed", "", "inner"
		sup, err := actor.Supervise(n, actor.Spec{Children: []actor.ChildSpec{renamed, anon, inner,
			actor.ChildFunc("own", worker, proc.WithName("other")),
			actor.ChildFunc("", worker, proc.WithName("hidden")),
			actor.ChildSupervisor("tree", actor.Spec{}, proc.WithName("forest")),
		}})
		if err != nil {
			t.Fatal(err)
		}
		_ = pidOf(t, n, "own")
		_ = pidOf(t, n, "tree")
		for _, name := range []string{"w", "s", "other", "hidden", "forest"} {
			if pid, ok := n.Whereis(name); ok {
				t.Errorf("%s is registered, as %v", name, pid)
			}
		}
		kids, err := actor.Children(t.Context(), n, sup)
		if err != nil || len(kids) != 6 || kids[0].PID != pidOf(t, n, "renamed") || kids[1].Name != "" || kids[2].PID != pidOf(t, n, "inner") {
			t.Fatalf("%+v, %v", kids, err)
		}
		send(t, n, "renamed", -1)
		restarted(t, n, "renamed", kids[0].PID)
	})
}

// Guards I26.
func TestChildInstanceKeepsItsOwnState(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		spec := actor.ChildInstance("first", func() (func(*P) error, []proc.SpawnOption) {
			starts := 0
			run := func(p *P) error {
				starts++
				return worker(p)
			}
			inspect := func() map[string]string { return map[string]string{"starts": strconv.Itoa(starts)} }
			return run, []proc.SpawnOption{proc.WithInspect(inspect)}
		})
		sup, err := actor.Supervise(n, actor.Spec{Children: []actor.ChildSpec{spec}})
		if err != nil {
			t.Fatal(err)
		}
		spec.Name = "second"
		second, err := actor.StartChild(t.Context(), n, sup, spec)
		if err != nil {
			t.Fatal(err)
		}
		check := func(pid proc.PID, want string) {
			t.Helper()
			got, err := n.Inspect(t.Context(), pid)
			if err != nil || got["starts"] != want {
				t.Fatalf("inspect %v: %v, %v; want %s starts", pid, got, err, want)
			}
		}
		first := pidOf(t, n, "first")
		check(first, "1")
		check(second, "1")
		send(t, n, "second", -1)
		check(restarted(t, n, "second", second), "2")
		check(first, "1")
	})
}

// Guards I26.
func TestAnonymousInstanceWaitsForItsPreviousProcess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		const delay = 200 * time.Millisecond
		slow := actor.ChildInstance("", func() (func(*P) error, []proc.SpawnOption) {
			return draining(delay), nil
		})
		_, err := actor.Supervise(n, actor.Spec{Strategy: actor.OneForAll, Children: []actor.ChildSpec{
			slow.WithShutdown(20 * time.Millisecond), actor.ChildFunc("crasher", worker),
		}})
		if err != nil {
			t.Fatal(err)
		}
		old := pidOf(t, n, "crasher")
		start := time.Now()
		send(t, n, "crasher", -1)
		restarted(t, n, "crasher", old)
		if time.Since(start) < delay {
			t.Fatal("restart passed an instance still using its state")
		}
	})
}

// Guards I16.
func TestChildHandlerIsFreshOnRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		n := c.Node("a")
		built := 0
		_, err := actor.Supervise(n, actor.Spec{Children: []actor.ChildSpec{
			actor.Child[*testpb.Ping]("counter", func() *counter { built++; return &counter{} }),
		}})
		if err != nil {
			t.Fatal(err)
		}
		addr := proc.Named[*testpb.Ping]("a", "counter")
		pidOf(t, n, "counter")
		_ = addr.Send(t.Context(), n, &testpb.Ping{N: 1})
		_ = addr.Send(t.Context(), n, &testpb.Ping{N: 1})
		if r, _ := addr.Call[*testpb.Pong](t.Context(), n, &testpb.Ping{}); r.GetN() != 2 {
			t.Fatalf("count %d", r.GetN())
		}
		old := pidOf(t, n, "counter")
		_ = addr.Send(t.Context(), n, &testpb.Ping{N: -1})
		restarted(t, n, "counter", old)
		if r, _ := addr.Call[*testpb.Pong](t.Context(), n, &testpb.Ping{}); r.GetN() != 0 {
			t.Fatalf("state survived a restart: %d", r.GetN())
		}
		if built != 2 {
			t.Fatalf("built %d handlers", built)
		}
		if actor.Permanent.String() != "permanent" || actor.Transient.String() != "transient" || actor.Temporary.String() != "temporary" {
			t.Fatal("restart strings")
		}
	})
}

// exitGate holds the first exit of the process named name, once armed, in
// OnExit: proc calls it once the process has left the registry with its
// name, and before its Down goes out.
type exitGate struct {
	name    string
	armed   atomic.Bool
	entered chan struct{}
	release chan struct{}
}

func (g *exitGate) OnExit(info proc.Info, _ string) {
	if info.Name == g.name && g.armed.CompareAndSwap(true, false) {
		close(g.entered)
		<-g.release
	}
}

func holdExit(t *testing.T, name string) (*proc.Node, *exitGate) {
	t.Helper()
	g := &exitGate{name: name, entered: make(chan struct{}), release: make(chan struct{})}
	g.armed.Store(true)
	n := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(proc.Hooks{OnExit: g.OnExit})}, "a").Node("a")
	return n, g
}

// Guards I05, I13.
func TestGroupRestartWaitsForExitReason(t *testing.T) {
	for _, tc := range []struct {
		name        string
		restart     actor.Restart
		significant bool
		exit        int64
	}{
		{"normal", actor.Transient, false, 0},
		{"abnormal", actor.Transient, false, -1},
		{"significant", actor.Transient, true, 0},
		{"temporary", actor.Temporary, true, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				n, g := holdExit(t, "gone")
				sup, err := actor.Supervise(n, actor.Spec{
					Strategy: actor.OneForAll, AutoShutdown: actor.AnySignificant, MaxRestarts: 1,
					Children: []actor.ChildSpec{
						actor.ChildFunc("before", worker),
						actor.ChildFunc("crasher", worker),
						actor.ChildFunc("gone", worker).WithRestart(tc.restart).WithSignificant(tc.significant),
					},
				})
				if err != nil {
					t.Fatal(err)
				}
				downs := watch(t, n, sup)
				before := pidOf(t, n, "before")
				first, other := pidOf(t, n, "gone"), pidOf(t, n, "crasher")
				send(t, n, "gone", tc.exit)
				<-g.entered
				send(t, n, "crasher", -1)
				synctest.Wait()
				_, early := n.Whereis("gone")
				lateStop := actor.StopChild(t.Context(), n, sup, first)
				// Only the last child's Down still holds up the restart.
				_, startErr := actor.StartChild(t.Context(), n, sup, actor.ChildFunc("", worker))
				close(g.release)
				if !errors.Is(startErr, actor.ErrBusy) {
					t.Fatalf("StartChild before the last Down: %v", startErr)
				}
				if lateStop == nil {
					t.Fatal("stopped a child awaiting its exit reason")
				}
				if early {
					t.Fatal("restarted before the first child's Down")
				}
				if tc.significant {
					if d := within(t, downs); d.Reason != proc.ReasonShutdown {
						t.Fatalf("supervisor exited with %q", d.Reason)
					}
					return
				}
				restarted(t, n, "before", before)
				restarted(t, n, "crasher", other)
				if tc.exit < 0 {
					restarted(t, n, "gone", first)
				} else if _, alive := n.Whereis("gone"); alive {
					t.Fatal("restarted a finished transient child")
				}
			})
		})
	}
}

// A slow retry outlives the intensity window. Exit must still end it.
// Guards I04.
func TestExitDuringSlowRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, g := holdExit(t, "crasher")
		var starts atomic.Int32
		slow := func(p *P) error {
			starts.Add(1)
			return draining(time.Second)(p)
		}
		sup, err := actor.Supervise(n, actor.Spec{
			Strategy: actor.OneForAll, Within: 500 * time.Millisecond, MaxRestarts: 1,
			Children: []actor.ChildSpec{actor.ChildFunc("slow", slow), actor.ChildFunc("crasher", worker)},
		})
		if err != nil {
			t.Fatal(err)
		}
		send(t, n, "crasher", -1)
		<-g.entered
		blocker, err := n.Spawn(worker, proc.WithName("crasher"))
		close(g.release)
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(2500 * time.Millisecond)
		before := starts.Load()
		if err := n.Exit(t.Context(), sup, "bye"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Second)
		_, alive := n.Process(sup)
		_ = n.Exit(t.Context(), blocker, "done")
		if before != 3 || starts.Load() != before || alive {
			t.Fatalf("starts before Exit: %d, after: %d, alive: %v", before, starts.Load(), alive)
		}
	})
}

// A start of a name whose child has gone, its Down still to come, is held,
// through a StopChild of another child too; StopChild forgets that child,
// whose Down then never comes, so the held start is answered then, with a
// new child.
// Guards I10.
func TestStartChildHeldThenStopChild(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := &exitGate{name: "w", entered: make(chan struct{}), release: make(chan struct{})}
		defer close(g.release)
		n := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(proc.Hooks{OnExit: g.OnExit})}, "a").Node("a")
		sup, err := actor.Supervise(n, actor.Spec{})
		if err != nil {
			t.Fatal(err)
		}
		first, err := actor.StartChild(t.Context(), n, sup, actor.ChildFunc("w", worker))
		if err != nil {
			t.Fatal(err)
		}
		other, err := actor.StartChild(t.Context(), n, sup, actor.ChildFunc("x", worker))
		if err != nil {
			t.Fatal(err)
		}
		g.armed.Store(true)
		send(t, n, "w", 0)
		<-g.entered
		var again proc.PID
		started := make(chan error, 1)
		go func() {
			var err error
			again, err = actor.StartChild(t.Context(), n, sup, actor.ChildFunc("w", worker))
			started <- err
		}()
		for _, stopped := range []string{"", "x"} {
			if stopped != "" {
				if err := actor.StopChild(t.Context(), n, sup, other); err != nil {
					t.Fatal(err)
				}
			}
			synctest.Wait()
			select {
			case err := <-started:
				t.Fatalf("a start answered before the Down of the child it names (%q stopped): %v, %v", stopped, again, err)
			default:
			}
		}
		if err := actor.StopChild(t.Context(), n, sup, first); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		select {
		case err := <-started:
			if err != nil || again == first || again != pidOf(t, n, "w") {
				t.Fatalf("%v, %v; first %v", again, err, first)
			}
		default:
			t.Fatal("the held start is still held once StopChild forgot the child")
		}
	})
}

// A call made once Node.Wait on a child returns, with its reason or
// ErrNoProc, is answered after the supervisor has restarted it: Children
// lists a new process each time.
// Guards I25.
func TestACallAfterAChildsExitSeesItRestarted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		sup, err := actor.Supervise(n, actor.Spec{MaxRestarts: 20, Children: []actor.ChildSpec{
			actor.Child("c", func() *counter { return &counter{} }),
		}})
		if err != nil {
			t.Fatal(err)
		}
		for range 10 {
			old, ok := n.Whereis("c")
			if !ok {
				t.Fatal("c is not registered")
			}
			send(t, n, "c", -1)
			if _, err := n.Wait(t.Context(), old); err != nil && !errors.Is(err, proc.ErrNoProc) {
				t.Fatal(err)
			}
			kids, err := actor.Children(t.Context(), n, sup)
			if err != nil {
				t.Fatal(err)
			}
			if pid := kids[0].PID; pid.IsZero() || pid == old {
				t.Fatalf("after %v exited, Children lists c as %v", old, kids[0])
			}
		}
	})
}
