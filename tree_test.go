package actor_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"braid.services/actor"
	"braid.services/actor/internal/testpb"
	actorv1 "braid.services/actor/proto/braid/actor/v1"
	"braid.services/proc"
	"braid.services/proc/proctest"
	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// draining exits, once told to, only after d: a graceful drain.
func draining(d time.Duration) func(*P) error {
	return func(p *P) error {
		<-p.Context().Done()
		time.Sleep(d)
		return errors.New("drained")
	}
}

// children is what Inspect shows of sup's children, by name.
func children(t *testing.T, n *proc.Node, sup proc.PID) map[string]string {
	t.Helper()
	insp, err := n.Inspect(t.Context(), sup)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	for k, v := range insp {
		if name, ok := strings.CutPrefix(k, "child."); ok {
			out[name] = v
		}
	}
	return out
}

// A parent restarts a child supervisor only once its whole subtree has
// stopped, however long that takes past the parent's Shutdown, so the new
// subtree never meets the old one: one crash stays one restart.
// Guards I07.
func TestSubtreeStopsBeforeItRestarts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, logs := logged(t)
		top, err := actor.Supervise(n, actor.Spec{Strategy: actor.OneForAll, Shutdown: 50 * time.Millisecond, Children: []actor.ChildSpec{
			actor.ChildSupervisor("inner", actor.Spec{Shutdown: time.Second, Children: []actor.ChildSpec{
				actor.ChildFunc("s1", draining(150*time.Millisecond)), actor.ChildFunc("s2", draining(150*time.Millisecond)),
			}}),
			actor.ChildFunc("crasher", worker),
		}})
		if err != nil {
			t.Fatal(err)
		}
		inner, s1 := pidOf(t, n, "inner"), pidOf(t, n, "s1")
		send(t, n, "crasher", -1)
		restarted(t, n, "inner", inner)
		restarted(t, n, "s1", s1)
		if _, alive := n.Process(top); !alive {
			t.Fatalf("one crash ended the tree:\n%s", logs)
		}
		if strings.Contains(logs.String(), "level=ERROR") || strings.Contains(logs.String(), "did not exit in time") {
			t.Fatalf("logs:\n%s", logs)
		}
	})
}

// A child's own Shutdown overrides the supervisor's: shorter for one that
// ignores Exit, Infinity for one whose drain takes long.
// Guards I07.
func TestChildShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, logs := logged(t)
		release := make(chan struct{})
		defer close(release)
		stubborn := func(p *P) error { <-release; return nil } // never looks at Exit
		_, err := actor.Supervise(n, actor.Spec{Strategy: actor.OneForAll, Shutdown: 20 * time.Millisecond, Children: []actor.ChildSpec{
			actor.ChildFunc("stubborn", stubborn).WithRestart(actor.Temporary).WithShutdown(40 * time.Millisecond),
			actor.ChildFunc("slow", draining(120*time.Millisecond)).WithShutdown(actor.Infinity),
			actor.ChildFunc("w", worker),
		}})
		if err != nil {
			t.Fatal(err)
		}
		slow, w := pidOf(t, n, "slow"), pidOf(t, n, "w")
		start := time.Now()
		send(t, n, "w", -1)
		restarted(t, n, "w", w)
		restarted(t, n, "slow", slow) // its name was free: it was waited for
		if took := time.Since(start); took < 160*time.Millisecond || took > 5*time.Second {
			t.Fatalf("the restart took %v", took)
		}
		if s := logs.String(); !strings.Contains(s, "child=stubborn") || strings.Contains(s, "child=slow") || strings.Contains(s, "level=ERROR") {
			t.Fatalf("logs:\n%s", s)
		}
	})
}

// When the node stops, a supervisor waiting for a slow child keeps waiting
// until it is gone.
func TestStopNodeWhileAChildDrains(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, logs := logged(t)
		if _, err := actor.Supervise(n, actor.Spec{Children: []actor.ChildSpec{
			actor.ChildFunc("slow", draining(200*time.Millisecond)).WithShutdown(actor.Infinity),
		}}); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := n.Stop(ctx); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(logs.String(), "did not exit in time") {
			t.Fatalf("gave up on the child:\n%s", logs)
		}
	})
}

// A supervisor's children can be anonymous: known by their PIDs, registered
// under no name.
func TestAnonymousChildren(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		n := c.Node("a")
		sup, err := actor.Supervise(n, actor.Spec{Children: []actor.ChildSpec{
			actor.ChildFunc("", worker), actor.ChildFunc("", worker),
		}})
		if err != nil {
			t.Fatal(err)
		}
		kids := children(t, n, sup)
		if len(kids) != 2 {
			t.Fatalf("%v", kids)
		}
		for name := range kids {
			if !strings.HasPrefix(name, "<a.") {
				t.Fatalf("an anonymous child shown as %q", name)
			}
		}
		for _, p := range n.Processes() {
			if p.Name != "" {
				t.Fatalf("%v registered as %q", p.PID, p.Name)
			}
		}
	})
}

// A process asks as itself, and reaches its supervisor by name.
func TestStartAndStopChildFromAProcess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		if _, err := actor.Supervise(n, actor.Spec{}, proc.WithName("pool")); err != nil {
			t.Fatal(err)
		}
		pool := proc.Name{Node: "a", Name: "pool"}
		done := make(chan error, 1)
		asker, err := n.Spawn(func(p *proc.Process[proto.Message]) error {
			child, err := actor.StartChild(p.Context(), p, pool, actor.ChildFunc("", worker).WithRestart(actor.Temporary))
			if err == nil {
				err = actor.StopChild(p.Context(), p, pool, child)
			}
			done <- err
			_, err = p.Receive() // stays, for its counters to be read
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := within(t, done); err != nil {
			t.Fatal(err)
		}
		if info, _ := n.Process(asker.PID()); info.Sent != 2 {
			t.Fatalf("the process sent %d calls, want 2: it asked as itself", info.Sent)
		}
	})
}

// StartChild adds children at runtime: a pool of anonymous ones, each
// forgotten once it ends for good, and named ones, which StopChild stops.
// Guards I11.
func TestStartAndStopChild(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		n := c.Node("a")
		sup, err := actor.Supervise(n, actor.Spec{})
		if err != nil {
			t.Fatal(err)
		}
		var pool []proc.PID
		for range 3 {
			pid, err := actor.StartChild(t.Context(), n, sup, actor.ChildFunc("", worker).WithRestart(actor.Temporary))
			if err != nil {
				t.Fatal(err)
			}
			if info, _ := n.Process(pid); info.Parent != sup || info.Links != 1 {
				t.Fatalf("%+v", info)
			}
			pool = append(pool, pid)
		}
		_ = proc.AddrOf[*testpb.Ping](pool[0]).Send(t.Context(), n, &testpb.Ping{N: -1}) // temporary: gone for good
		until(t, "the supervisor forgets its temporary child", func() bool { return len(children(t, n, sup)) == 2 })

		// A transient one comes back after a crash, and is forgotten after a
		// normal exit.
		trans, err := actor.StartChild(t.Context(), n, sup, actor.ChildFunc("", worker).WithRestart(actor.Transient))
		if err != nil {
			t.Fatal(err)
		}
		_ = proc.AddrOf[*testpb.Ping](trans).Send(t.Context(), n, &testpb.Ping{N: -1})
		until(t, "the transient child restarts", func() bool {
			for _, v := range children(t, n, sup) {
				if strings.Contains(v, "restarts=1") {
					return true
				}
			}
			return false
		})
		for name, v := range children(t, n, sup) {
			if strings.Contains(v, "restarts=1") {
				pid := strings.Fields(v)[0]
				if pid == trans.String() || name != pid {
					t.Fatalf("%s: %s", name, v)
				}
			}
		}

		// A named one is registered; StopChild stops it and the supervisor
		// forgets it.
		dyn, err := actor.StartChild(t.Context(), n, sup, actor.ChildFunc("dyn", worker))
		if err != nil {
			t.Fatal(err)
		}
		if pid, _ := n.Whereis("dyn"); pid != dyn {
			t.Fatalf("dyn is %v", pid)
		}
		if pid, err := actor.StartChild(t.Context(), n, sup, actor.ChildFunc("dyn", worker)); !errors.Is(err, actor.ErrAlreadyStarted) || pid != dyn {
			t.Fatalf("a second dyn: %v, %v", pid, err)
		}
		downs := watch(t, n, dyn)
		if err := actor.StopChild(t.Context(), n, sup, dyn); err != nil {
			t.Fatal(err)
		}
		if d := within(t, downs); d.Reason != proc.ReasonShutdown {
			t.Fatalf("%+v", d)
		}
		if _, ok := children(t, n, sup)["dyn"]; ok {
			t.Fatal("dyn is still a child")
		}
		if err := actor.StopChild(t.Context(), n, sup, dyn); err == nil {
			t.Fatal("stopped a child twice")
		}
		// From another node, too.
		if err := actor.StopChild(t.Context(), c.Node("b"), sup, pool[1]); err != nil {
			t.Fatal(err)
		}
		if _, alive := n.Process(pool[1]); alive {
			t.Fatal("still running")
		}
	})
}

// A StartChild of a name that runs starts nothing and answers with the
// process that runs it, whether the supervisor started it from its Spec or
// StartChild did, and when it is a restart: a caller that keeps no record
// of its own children is not misled by one. Once the child has ended for
// good, the name starts afresh.
// Guards I10.
func TestStartChildOfARunningName(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		sup, err := actor.Supervise(n, actor.Spec{Children: []actor.ChildSpec{actor.ChildFunc("static", worker)}})
		if err != nil {
			t.Fatal(err)
		}
		if pid, err := actor.StartChild(t.Context(), n, sup, actor.ChildFunc("static", worker)); !errors.Is(err, actor.ErrAlreadyStarted) || pid != pidOf(t, n, "static") {
			t.Fatalf("static: %v, %v", pid, err)
		}

		room := actor.ChildFunc("room", worker).WithRestart(actor.Transient)
		first, err := actor.StartChild(t.Context(), n, sup, room)
		if err != nil {
			t.Fatal(err)
		}
		send(t, n, "room", -1) // a crash: the supervisor restarts it
		synctest.Wait()
		again := restarted(t, n, "room", first)
		if pid, err := actor.StartChild(t.Context(), n, sup, room); !errors.Is(err, actor.ErrAlreadyStarted) || pid != again {
			t.Fatalf("a restarted room: %v, %v", pid, err)
		}
		send(t, n, "room", 0) // ends for good: forgotten
		synctest.Wait()
		fresh, err := actor.StartChild(t.Context(), n, sup, room)
		if err != nil || fresh == again || fresh != pidOf(t, n, "room") {
			t.Fatalf("a room started afresh: %v, %v", fresh, err)
		}
		if kids, err := actor.Children(t.Context(), n, sup); err != nil || len(kids) != 2 {
			t.Fatalf("children %v, %v", kids, err)
		}
	})
}

// Children lists a supervisor's children in the order it starts them, as
// it knows them: each one's name and PID, its restart policy and how often
// it was restarted, and whether it is a supervisor; one that ended for good
// is listed with no PID. A caller on another node gets the same.
func TestChildren(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		n := c.Node("a")
		sup, err := actor.Supervise(n, actor.Spec{Children: []actor.ChildSpec{
			actor.ChildFunc("w", worker),
			actor.ChildSupervisor("inner", actor.Spec{Children: []actor.ChildSpec{actor.ChildFunc("i", worker)}}),
			actor.ChildFunc("done", worker).WithRestart(actor.Transient),
		}})
		if err != nil {
			t.Fatal(err)
		}
		anon, err := actor.StartChild(t.Context(), n, sup, actor.ChildFunc("", worker).WithRestart(actor.Temporary))
		if err != nil {
			t.Fatal(err)
		}
		w := pidOf(t, n, "w")
		send(t, n, "w", -1)
		send(t, n, "done", 0)
		synctest.Wait()
		want := []actor.ChildInfo{
			{Name: "w", PID: restarted(t, n, "w", w), Restart: actor.Permanent, Restarts: 1},
			{Name: "inner", PID: pidOf(t, n, "inner"), Restart: actor.Permanent, Supervisor: true},
			{Name: "done", Restart: actor.Transient},
			{PID: anon, Restart: actor.Temporary},
		}
		for _, from := range []*proc.Node{n, c.Node("b")} {
			if got, err := actor.Children(t.Context(), from, sup); err != nil || !slices.Equal(got, want) {
				t.Fatalf("from %s: %+v, %v", from.ID().Name, got, err)
			}
		}
		if _, err := actor.Children(t.Context(), n, anon); err == nil {
			t.Fatal("a worker listed its children")
		}
	})
}

// What StartChild refuses: a caller on another node, a spec it would
// refuse in Spec, a child that cannot start; and what a supervisor refuses
// from a call.
// Guards I11, I12.
func TestStartChildRefusals(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		n := c.Node("a")
		sup, err := actor.Supervise(n, actor.Spec{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := actor.StartChild(t.Context(), c.Node("b"), sup, actor.ChildFunc("", worker)); err == nil || !strings.Contains(err.Error(), "only from the supervisor's node") {
			t.Fatalf("StartChild from another node: %v", err)
		}
		if _, err := actor.StartChild(t.Context(), n, sup, actor.ChildFunc("x", worker).WithRestart(actor.Transient).WithSignificant(true)); err == nil {
			t.Fatal("a significant child under a supervisor that never shuts down")
		}
		_, _ = n.Spawn(worker, proc.WithName("taken"))
		if _, err := actor.StartChild(t.Context(), n, sup, actor.ChildFunc("taken", worker)); err == nil {
			t.Fatal("started a child under a taken name")
		}
		for _, req := range []*actorv1.Control{{}, {Op: &actorv1.Control_Start{Start: 1 << 60}}} {
			if _, err := proc.AddrOf[proto.Message](sup).Call[*procv1.PID](t.Context(), n, req); err == nil {
				t.Fatalf("%v accepted", req)
			}
		}
		if len(children(t, n, sup)) != 0 {
			t.Fatal("a refused child was kept")
		}
	})
}

// A group restart stops a temporary child for good; one StartChild added is
// then forgotten.
// Guards I05, I11.
func TestGroupRestartForgetsTemporaryChildren(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		n := c.Node("a")
		sup, err := actor.Supervise(n, actor.Spec{Strategy: actor.OneForAll, Children: []actor.ChildSpec{actor.ChildFunc("w", worker)}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := actor.StartChild(t.Context(), n, sup, actor.ChildFunc("", worker).WithRestart(actor.Temporary)); err != nil {
			t.Fatal(err)
		}
		w := pidOf(t, n, "w")
		send(t, n, "w", -1)
		restarted(t, n, "w", w)
		until(t, "the temporary child is forgotten", func() bool { return len(children(t, n, sup)) == 1 })
	})
}

// Significant children end their supervisor, with reason shutdown: when any
// ends for good, or when all have, as AutoShutdown says. A significant
// child that is restarted, or that StopChild stops, does not.
// Guards I13.
func TestSignificantChildren(t *testing.T) {
	t.Run("any", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			n := proctest.New(t, "a").Node("a")
			sup, err := actor.Supervise(n, actor.Spec{AutoShutdown: actor.AnySignificant, Children: []actor.ChildSpec{
				actor.ChildFunc("job", worker).WithRestart(actor.Transient).WithSignificant(true),
				actor.ChildFunc("job2", worker).WithRestart(actor.Transient).WithSignificant(true),
				actor.ChildFunc("other", worker),
			}})
			if err != nil {
				t.Fatal(err)
			}
			downs := watch(t, n, sup)
			other := watch(t, n, pidOf(t, n, "other"))
			job2 := watch(t, n, pidOf(t, n, "job2"))
			job := pidOf(t, n, "job")
			send(t, n, "job", -1) // a crash: restarted
			restarted(t, n, "job", job)
			if insp, _ := n.Inspect(t.Context(), sup); insp["auto_shutdown"] != "any_significant" {
				t.Fatalf("%v", insp)
			}
			send(t, n, "job", 0) // done: the supervisor ends, job2 running or not
			if d := within(t, downs); d.Reason != proc.ReasonShutdown {
				t.Fatalf("%+v", d)
			}
			if d := within(t, other); d.Reason != proc.ReasonShutdown {
				t.Fatalf("other: %+v", d)
			}
			if d := within(t, job2); d.Reason != proc.ReasonShutdown {
				t.Fatalf("job2: %+v", d)
			}
		})
	})
	t.Run("all", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			n := proctest.New(t, "a").Node("a")
			sup, err := actor.Supervise(n, actor.Spec{AutoShutdown: actor.AllSignificant, Children: []actor.ChildSpec{
				actor.ChildFunc("j1", worker).WithRestart(actor.Temporary).WithSignificant(true),
				actor.ChildFunc("j2", worker).WithRestart(actor.Temporary).WithSignificant(true),
				actor.ChildFunc("j3", worker).WithRestart(actor.Temporary).WithSignificant(true),
				actor.ChildFunc("other", worker), // not significant: it ends with the supervisor
			}})
			if err != nil {
				t.Fatal(err)
			}
			downs := watch(t, n, sup)
			if err := actor.StopChild(t.Context(), n, sup, pidOf(t, n, "j3")); err != nil {
				t.Fatal(err)
			}
			send(t, n, "j1", 0)
			until(t, "the supervisor saw j1 end", func() bool { return strings.HasPrefix(children(t, n, sup)["j1"], "stopped") })
			if _, alive := n.Process(sup); !alive {
				t.Fatal("ended with a significant child left")
			}
			send(t, n, "j2", -1)
			if d := within(t, downs); d.Reason != proc.ReasonShutdown {
				t.Fatalf("%+v", d)
			}
		})
	})
}

// A named child that outlives its Shutdown keeps its name until it exits:
// a restart that reaches it waits for that, in order, while the supervisor
// goes on answering, instead of failing on the name and giving up.
// Guards I02, I08.
func TestRestartWaitsForAStuckChild(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, logs := logged(t)
		sup, err := actor.Supervise(n, actor.Spec{Strategy: actor.OneForAll, Shutdown: 30 * time.Millisecond, Children: []actor.ChildSpec{
			actor.ChildFunc("stuck", draining(200*time.Millisecond)),
			actor.ChildFunc("crasher", worker),
		}})
		if err != nil {
			t.Fatal(err)
		}
		added, err := actor.StartChild(t.Context(), n, sup, actor.ChildFunc("added", worker))
		if err != nil {
			t.Fatal(err)
		}
		stuck, crasher := pidOf(t, n, "stuck"), pidOf(t, n, "crasher")
		send(t, n, "crasher", -1)
		until(t, "the restart waits", func() bool { return strings.Contains(logs.String(), "restart waits") })
		if kids := children(t, n, sup); !strings.HasPrefix(kids["crasher"], "stopped") || !strings.HasPrefix(kids["stuck"], "waiting "+stuck.String()) {
			t.Fatalf("started before the child before it: %v", kids) // and the supervisor answered
		}
		kids, err := actor.Children(t.Context(), n, sup)
		if err != nil || len(kids) != 3 || kids[2].Name != "added" || slices.ContainsFunc(kids, func(k actor.ChildInfo) bool { return !k.Restarting || !k.PID.IsZero() }) {
			t.Fatalf("children while the restart waits: %+v, %v", kids, err)
		}
		if _, err := actor.StartChild(t.Context(), n, sup, actor.ChildFunc("", worker)); !errors.Is(err, actor.ErrBusy) {
			t.Fatalf("StartChild while a restart waits: %v", err)
		}
		restarted(t, n, "stuck", stuck)
		restarted(t, n, "crasher", crasher)
		restarted(t, n, "added", added)
		if strings.Contains(logs.String(), "level=ERROR") {
			t.Fatalf("logs:\n%s", logs)
		}
	})
}

// The same one level down: a child supervisor ends only once its stuck
// child has, so its parent never starts a new subtree beside it.
// Guards I08.
func TestStuckChildInASubtree(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, logs := logged(t)
		top, err := actor.Supervise(n, actor.Spec{Strategy: actor.OneForAll, Children: []actor.ChildSpec{
			actor.ChildSupervisor("inner", actor.Spec{Shutdown: 30 * time.Millisecond, Children: []actor.ChildSpec{
				actor.ChildFunc("s1", draining(200*time.Millisecond)),
			}}),
			actor.ChildFunc("crasher", worker),
		}})
		if err != nil {
			t.Fatal(err)
		}
		s1 := pidOf(t, n, "s1")
		send(t, n, "crasher", -1)
		restarted(t, n, "s1", s1)
		if _, alive := n.Process(top); !alive || strings.Contains(logs.String(), "level=ERROR") {
			t.Fatalf("alive %v, logs:\n%s", alive, logs)
		}
	})
}

// StopChild of a stuck named child returns after its Shutdown; the
// supervisor keeps it, stopped, until it exits, then forgets it.
// Guards I08, I11.
func TestStopAStuckChild(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		n := c.Node("a")
		sup, err := actor.Supervise(n, actor.Spec{})
		if err != nil {
			t.Fatal(err)
		}
		stuck, err := actor.StartChild(t.Context(), n, sup, actor.ChildFunc("stuck", draining(150*time.Millisecond)).WithShutdown(20*time.Millisecond))
		if err != nil {
			t.Fatal(err)
		}
		if err := actor.StopChild(t.Context(), n, sup, stuck); err != nil {
			t.Fatal(err)
		}
		if _, alive := n.Process(stuck); !alive {
			t.Fatal("not stuck after all")
		}
		if kids := children(t, n, sup); !strings.HasPrefix(kids["stuck"], "stopped") {
			t.Fatalf("%v", kids)
		}
		// Stopped for good, it is no child of the supervisor's any more.
		if kids, err := actor.Children(t.Context(), n, sup); err != nil || len(kids) != 0 {
			t.Fatalf("children %+v, %v", kids, err)
		}
		until(t, "the supervisor forgets it", func() bool { return len(children(t, n, sup)) == 0 })
	})
}

// A worker has 5s to exit once told to, unless its Spec or its ChildSpec
// says otherwise: one that takes 4s is waited for, not left behind, and one
// that takes 6s is left behind at 5s.
// Guards I07.
func TestDefaultShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, logs := logged(t)
		sup, err := actor.Supervise(n, actor.Spec{Children: []actor.ChildSpec{
			actor.ChildFunc("slow", draining(4*time.Second)),
			actor.ChildFunc("slower", draining(6*time.Second)),
		}})
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		if err := actor.StopChild(t.Context(), n, sup, pidOf(t, n, "slow")); err != nil || time.Since(start) != 4*time.Second {
			t.Fatalf("stopped after %v: %v", time.Since(start), err)
		}
		if strings.Contains(logs.String(), "did not exit in time") {
			t.Fatalf("logs:\n%s", logs)
		}
		start = time.Now()
		if err := actor.StopChild(t.Context(), n, sup, pidOf(t, n, "slower")); err != nil || time.Since(start) != 5*time.Second {
			t.Fatalf("stopped after %v: %v", time.Since(start), err)
		}
		if !strings.Contains(logs.String(), "did not exit in time") {
			t.Fatalf("logs:\n%s", logs)
		}
	})
}

// A child StopChild stopped that outlives its Shutdown is kept, stopped,
// until it exits: Children no longer lists it, the supervisor goes on with
// its other children, and its end waits for it, so its name is free once the
// supervisor is gone. It is told to exit, and reported late, once.
// Guards I08.
func TestAStoppedChildStillExitingIsWaitedFor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, logs := logged(t)
		sup, err := actor.Supervise(n, actor.Spec{Children: []actor.ChildSpec{
			actor.ChildFunc("crasher", worker),
			actor.ChildFunc("stuck", draining(150*time.Millisecond)).WithShutdown(20 * time.Millisecond),
		}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := actor.StartChild(t.Context(), n, sup, actor.ChildFunc("after", worker)); err != nil {
			t.Fatal(err)
		}
		downs := watch(t, n, sup)
		stuck := pidOf(t, n, "stuck")
		if err := actor.StopChild(t.Context(), n, sup, stuck); err != nil {
			t.Fatal(err)
		}
		kids, err := actor.Children(t.Context(), n, sup)
		if err != nil || len(kids) != 2 || kids[0].Name != "crasher" || kids[1].Name != "after" {
			t.Fatalf("children %+v, %v", kids, err)
		}
		crasher := pidOf(t, n, "crasher")
		send(t, n, "crasher", -1)
		restarted(t, n, "crasher", crasher)
		_ = n.Exit(t.Context(), sup, "killed")
		within(t, downs)
		if _, alive := n.Process(stuck); alive {
			t.Fatal("the supervisor ended before its stopped child")
		}
		if got := strings.Count(logs.String(), "did not exit in time"); got != 1 {
			t.Fatalf("reported late %d times:\n%s", got, logs)
		}
	})
}

// A start of a name an old process holds past its Shutdown is answered
// ErrBusy at once, after StopChild or while a restart waits for it, and
// succeeds once that process has exited. The old process may be the caller:
// one that starts its own name on its way out is answered, and exits. A
// Spec's temporary child a group restart left so is not coming back: a
// start of its name is refused at once, as a second child of the name.
// Guards I08.
func TestStartChildOfANameAnOldProcessHolds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		sup, err := actor.Supervise(n, actor.Spec{Strategy: actor.OneForAll, Shutdown: 20 * time.Millisecond, Children: []actor.ChildSpec{
			actor.ChildFunc("crasher", worker),
			actor.ChildFunc("stuck", draining(150*time.Millisecond)),
		}})
		if err != nil {
			t.Fatal(err)
		}
		own := make(chan error, 1)
		pid, err := actor.StartChild(t.Context(), n, sup, actor.ChildFunc("w", func(p *P) error {
			<-p.Context().Done()
			time.Sleep(30 * time.Millisecond)
			_, err := actor.StartChild(context.Background(), p, p.Parent(), actor.ChildFunc("w", worker))
			own <- err
			time.Sleep(120 * time.Millisecond)
			return errors.New("drained")
		}).WithShutdown(20*time.Millisecond))
		if err != nil {
			t.Fatal(err)
		}
		if err := actor.StopChild(t.Context(), n, sup, pid); err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		if _, err := actor.StartChild(t.Context(), n, sup, actor.ChildFunc("w", worker)); !errors.Is(err, actor.ErrBusy) || time.Since(start) != 0 {
			t.Fatalf("after %v: %v", time.Since(start), err)
		}
		if err := within(t, own); !errors.Is(err, actor.ErrBusy) {
			t.Fatalf("its own name: %v", err)
		}
		if _, err := n.Wait(t.Context(), pid); err != nil {
			t.Fatal(err)
		}
		synctest.Wait() // the supervisor handles its Down
		if again, err := actor.StartChild(t.Context(), n, sup, actor.ChildFunc("w", worker)); err != nil || again == pid {
			t.Fatalf("%v, %v", again, err)
		}

		stuck := pidOf(t, n, "stuck")
		send(t, n, "crasher", -1) // the restart leaves stuck behind at 20ms, and waits for it
		synctest.Wait()
		if _, err := actor.StartChild(t.Context(), n, sup, actor.ChildFunc("stuck", worker)); !errors.Is(err, actor.ErrBusy) {
			t.Fatalf("while a restart waits: %v", err)
		}
		restarted(t, n, "stuck", stuck)

		sup, err = actor.Supervise(n, actor.Spec{Strategy: actor.OneForAll, Shutdown: 20 * time.Millisecond, Children: []actor.ChildSpec{
			actor.ChildFunc("crasher2", worker),
			actor.ChildFunc("tmp", draining(150*time.Millisecond)).WithRestart(actor.Temporary),
		}})
		if err != nil {
			t.Fatal(err)
		}
		crasher2 := pidOf(t, n, "crasher2")
		send(t, n, "crasher2", -1) // the restart leaves tmp behind at 20ms, for good
		restarted(t, n, "crasher2", crasher2)
		if _, err := actor.StartChild(t.Context(), n, sup, actor.ChildFunc("tmp", worker)); err == nil || errors.Is(err, actor.ErrBusy) || !strings.Contains(err.Error(), "two children") {
			t.Fatalf("a Spec's temporary child left behind: %v", err)
		}
	})
}

// A Spec's child that has ended for good keeps its name in the supervisor,
// listed with no PID: StartChild of that name is refused, as two children of
// one name are, and StopChild of its last PID is refused, as it does not run.
// Guards I14.
func TestAFinishedChildKeepsItsName(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		sup, err := actor.Supervise(n, actor.Spec{Children: []actor.ChildSpec{
			actor.ChildFunc("done", worker).WithRestart(actor.Transient),
		}})
		if err != nil {
			t.Fatal(err)
		}
		done := pidOf(t, n, "done")
		send(t, n, "done", 0)
		until(t, "the supervisor saw done end", func() bool { return strings.HasPrefix(children(t, n, sup)["done"], "stopped") })
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if _, err := actor.StartChild(ctx, n, sup, actor.ChildFunc("done", worker)); err == nil || !strings.Contains(err.Error(), `two children named "done"`) {
			t.Fatalf("StartChild of a finished child's name: %v", err)
		}
		for _, name := range []string{"done", "branch"} {
			branch := actor.ChildSupervisor("branch", actor.Spec{Children: []actor.ChildSpec{actor.ChildFunc(name, worker)}})
			if _, err := actor.StartChild(ctx, n, sup, branch); err == nil || !strings.Contains(err.Error(), "two children named") {
				t.Fatalf("StartChild with duplicate %q in a subtree: %v", name, err)
			}
		}
		if err := actor.StopChild(ctx, n, sup, done); err == nil || !strings.Contains(err.Error(), "not a running child") {
			t.Fatalf("StopChild of a finished child: %v", err)
		}
		if kids, err := actor.Children(ctx, n, sup); err != nil || len(kids) != 1 || kids[0].Name != "done" || !kids[0].PID.IsZero() {
			t.Fatalf("children %+v, %v", kids, err)
		}
	})
}

// A child supervisor can be started and stopped at runtime; stopping it
// waits for its subtree, past the supervisor's Shutdown.
// Guards I07.
func TestStartAndStopAChildSupervisor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		n := c.Node("a")
		sup, err := actor.Supervise(n, actor.Spec{Shutdown: 20 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		inner, err := actor.StartChild(t.Context(), n, sup, actor.ChildSupervisor("inner", actor.Spec{Children: []actor.ChildSpec{
			actor.ChildFunc("leaf", draining(100*time.Millisecond)),
		}}))
		if err != nil {
			t.Fatal(err)
		}
		leaf := pidOf(t, n, "leaf")
		if err := actor.StopChild(t.Context(), n, sup, inner); err != nil {
			t.Fatal(err)
		}
		if _, alive := n.Process(leaf); alive {
			t.Fatal("StopChild returned before the subtree stopped")
		}
	})
}

// A StartChild that fails, here because its caller gave up while the
// supervisor waited, or because the supervisor was busy, starts nothing.
// Guards I11.
func TestStartChildThatFailsStartsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		n := c.Node("a")
		sup, err := actor.Supervise(n, actor.Spec{Children: []actor.ChildSpec{
			actor.ChildFunc("slow", draining(200*time.Millisecond)).WithShutdown(actor.Infinity),
		}})
		if err != nil {
			t.Fatal(err)
		}
		slow := pidOf(t, n, "slow")
		stopped := make(chan error, 1)
		go func() { stopped <- actor.StopChild(context.Background(), n, sup, slow) }()
		until(t, "the supervisor is busy", func() bool {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
			defer cancel()
			_, err := n.Inspect(ctx, sup)
			return err != nil
		})
		short, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
		defer cancel()
		if _, err := actor.StartChild(short, n, sup, actor.ChildFunc("late", worker)); !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, actor.ErrBusy) {
			t.Fatalf("got %v", err)
		}
		if err := <-stopped; err != nil {
			t.Fatal(err)
		}
		if kids := children(t, n, sup); len(kids) != 0 {
			t.Fatalf("started after all: %v", kids)
		}
	})
}

// Children StartChild adds come after the others in RestForOne.
// Guards I01.
func TestRestForOneWithAddedChildren(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		n := c.Node("a")
		sup, err := actor.Supervise(n, actor.Spec{Strategy: actor.RestForOne, Children: []actor.ChildSpec{actor.ChildFunc("w", worker)}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := actor.StartChild(t.Context(), n, sup, actor.ChildFunc("added", worker)); err != nil {
			t.Fatal(err)
		}
		w, added := pidOf(t, n, "w"), pidOf(t, n, "added")
		send(t, n, "w", -1)
		w = restarted(t, n, "w", w)
		added = restarted(t, n, "added", added)
		send(t, n, "added", -1)
		restarted(t, n, "added", added)
		if pidOf(t, n, "w") != w {
			t.Fatal("a child before the crash was restarted")
		}
	})
}

// AllSignificant counts a significant child a restart owes a start: while
// that restart waits for the child's previous process to exit, another
// significant child that ends does not end the supervisor.
// Guards I13.
func TestAllSignificantCountsAChildDueToRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, logs := logged(t)
		sup, err := actor.Supervise(n, actor.Spec{Strategy: actor.RestForOne, AutoShutdown: actor.AllSignificant, Shutdown: 30 * time.Millisecond, Children: []actor.ChildSpec{
			actor.ChildFunc("done", worker).WithRestart(actor.Transient).WithSignificant(true),
			actor.ChildFunc("crasher", worker),
			actor.ChildFunc("stuck", draining(200*time.Millisecond)).WithRestart(actor.Transient).WithSignificant(true),
		}})
		if err != nil {
			t.Fatal(err)
		}
		stuck := pidOf(t, n, "stuck")
		send(t, n, "crasher", -1)
		until(t, "the restart waits", func() bool { return strings.Contains(logs.String(), "restart waits") })
		send(t, n, "done", 0)
		until(t, "the supervisor saw done end", func() bool { return strings.HasPrefix(children(t, n, sup)["done"], "stopped") })
		restarted(t, n, "stuck", stuck)
		if _, alive := n.Process(sup); !alive {
			t.Fatal("ended while a significant child was due to restart")
		}
	})
}

// A significant child StartChild added counts; one a group restart stops
// for good does not end the supervisor.
// Guards I13.
func TestSignificantChildrenAddedOrStopped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		n := c.Node("a")
		sup, err := actor.Supervise(n, actor.Spec{Strategy: actor.OneForAll, AutoShutdown: actor.AnySignificant, Children: []actor.ChildSpec{
			actor.ChildFunc("temp", worker).WithRestart(actor.Temporary).WithSignificant(true),
			actor.ChildFunc("w", worker),
		}})
		if err != nil {
			t.Fatal(err)
		}
		downs := watch(t, n, sup)
		w := pidOf(t, n, "w")
		send(t, n, "w", -1) // the group restart stops temp for good
		restarted(t, n, "w", w)
		until(t, "temp stopped", func() bool { return strings.HasPrefix(children(t, n, sup)["temp"], "stopped") })
		if _, alive := n.Process(sup); !alive {
			t.Fatal("ended by a significant child it stopped itself")
		}
		if _, err := actor.StartChild(t.Context(), n, sup, actor.ChildFunc("job", worker).WithRestart(actor.Transient).WithSignificant(true)); err != nil {
			t.Fatal(err)
		}
		send(t, n, "job", 0)
		if d := within(t, downs); d.Reason != proc.ReasonShutdown {
			t.Fatalf("%+v", d)
		}
	})
}

// Guards I09.
func TestHeldCallDuringStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, g := holdExit(t, "gone")
		ask := make(chan struct{})
		answered := make(chan error, 1)
		caller := func(p *P) error {
			<-ask
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_, err := actor.Children(ctx, p, p.Parent())
			answered <- err
			return nil
		}
		sup, err := actor.Supervise(n, actor.Spec{Children: []actor.ChildSpec{
			actor.ChildFunc("caller", caller).WithShutdown(actor.Infinity),
		}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := actor.StartChild(t.Context(), n, sup, actor.ChildFunc("gone", worker).WithRestart(actor.Temporary)); err != nil {
			t.Fatal(err)
		}
		send(t, n, "gone", 0)
		<-g.entered
		close(ask)
		started := make(chan error, 1)
		go func() {
			_, err := actor.StartChild(t.Context(), n, sup, actor.ChildFunc("gone", worker))
			started <- err
		}()
		synctest.Wait() // Both calls are held for gone's Down.
		start := time.Now()
		err = actor.StopChild(t.Context(), n, sup, pidOf(t, n, "caller"))
		close(g.release)
		if err != nil {
			t.Fatal(err)
		}
		if err := <-answered; !errors.Is(err, actor.ErrBusy) || time.Since(start) != 100*time.Millisecond {
			t.Fatalf("held call got %v after %v", err, time.Since(start))
		}
		if err := within(t, started); !errors.Is(err, actor.ErrBusy) {
			t.Fatalf("held start got %v", err)
		}
		synctest.Wait()
		if _, ok := n.Whereis("gone"); ok {
			t.Fatal("a refused start still ran")
		}
	})
}

// A receive hook keeps the supervisor busy past the child's exit or timeout.
// Guards I07.
func TestBusyMailboxDoesNotExtendShutdown(t *testing.T) {
	for _, delay := range []time.Duration{60 * time.Millisecond, time.Second} {
		synctest.Test(t, func(t *testing.T) {
			hooks := proc.Hooks{OnReceive: func(r proc.ReceiveInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
				if _, ok := r.Body.(*testpb.Ping); ok {
					time.Sleep(time.Millisecond)
				}
				return md, nil
			}}
			n := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(hooks)}, "a").Node("a")
			sup, err := actor.Supervise(n, actor.Spec{})
			if err != nil {
				t.Fatal(err)
			}
			const shutdown = 80 * time.Millisecond
			pid, err := actor.StartChild(t.Context(), n, sup, actor.ChildFunc("", draining(delay)).WithShutdown(shutdown))
			if err != nil {
				t.Fatal(err)
			}
			start := time.Now()
			stopped := make(chan error, 1)
			go func() { stopped <- actor.StopChild(t.Context(), n, sup, pid) }()
			synctest.Wait()
			for range 200 {
				if err := proc.AddrOf[proto.Message](sup).Send(t.Context(), n, &testpb.Ping{}); err != nil {
					t.Fatal(err)
				}
			}
			if err := within(t, stopped); err != nil || time.Since(start) > min(shutdown, delay)+time.Millisecond {
				t.Fatalf("StopChild returned %v after %v", err, time.Since(start))
			}
		})
	}
}

// A child that calls its supervisor while it exits, as a Terminate may, is
// answered at once, and what it sends is handled after: the supervisor's
// wait for it does not wait for its call.
// Guards I09.
func TestChildCallingItsSupervisorWhileItExits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		n := c.Node("a")
		answered := make(chan error, 1)
		polite := func(p *P) error {
			<-p.Context().Done()
			_ = proc.AddrOf[proto.Message](p.Parent()).Send(context.Background(), n, &testpb.Ping{N: 1})
			answered <- actor.StopChild(context.Background(), n, p.Parent(), p.PID())
			return nil
		}
		sup, err := actor.Supervise(n, actor.Spec{Strategy: actor.OneForAll, Children: []actor.ChildSpec{
			actor.ChildFunc("polite", polite).WithShutdown(actor.Infinity),
			actor.ChildFunc("crasher", worker),
		}})
		if err != nil {
			t.Fatal(err)
		}
		polite1, crasher := pidOf(t, n, "polite"), pidOf(t, n, "crasher")
		start := time.Now()
		send(t, n, "crasher", -1)
		if err := within(t, answered); !errors.Is(err, actor.ErrBusy) || time.Since(start) != 100*time.Millisecond {
			t.Fatalf("the call got %v after %v", err, time.Since(start))
		}
		restarted(t, n, "polite", polite1)
		restarted(t, n, "crasher", crasher)
		downs := watch(t, n, sup)
		_ = n.Exit(t.Context(), sup, "bye") // and on its own way out
		if err := within(t, answered); err == nil {
			t.Fatal("answered")
		}
		if d := within(t, downs); d.Reason != "bye" {
			t.Fatalf("%+v", d)
		}
	})
}

// An anonymous child supervisor's subtree holds names too: its parent
// starts it again only once it has ended, however long past its Shutdown.
// Guards I08.
func TestAnonymousChildSupervisorOutlivesItsShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, logs := logged(t)
		top, err := actor.Supervise(n, actor.Spec{Strategy: actor.OneForAll, Children: []actor.ChildSpec{
			actor.ChildSupervisor("", actor.Spec{Shutdown: 20 * time.Millisecond, Children: []actor.ChildSpec{
				actor.ChildFunc("s1", draining(200*time.Millisecond)),
			}}).WithShutdown(40 * time.Millisecond),
			actor.ChildFunc("crasher", worker),
		}})
		if err != nil {
			t.Fatal(err)
		}
		s1 := pidOf(t, n, "s1")
		send(t, n, "crasher", -1)
		restarted(t, n, "s1", s1)
		if _, alive := n.Process(top); !alive || strings.Contains(logs.String(), "level=ERROR") {
			t.Fatalf("alive %v, logs:\n%s", alive, logs)
		}
	})
}

// A Down is kept, whether it came before or after the wait reached 100ms.
// Guards I09.
func TestADownDuringALongWaitIsHandledAfter(t *testing.T) {
	for _, delay := range []time.Duration{10 * time.Millisecond, 170 * time.Millisecond} {
		synctest.Test(t, func(t *testing.T) {
			n := proctest.New(t, "a").Node("a")
			sup, err := actor.Supervise(n, actor.Spec{Children: []actor.ChildSpec{
				actor.ChildFunc("slow", draining(300*time.Millisecond)),
				actor.ChildFunc("crasher", worker),
			}})
			if err != nil {
				t.Fatal(err)
			}
			slow, crasher := pidOf(t, n, "slow"), pidOf(t, n, "crasher")
			stopped := make(chan error, 1)
			go func() { stopped <- actor.StopChild(context.Background(), n, sup, slow) }()
			time.Sleep(delay)
			send(t, n, "crasher", -1)
			synctest.Wait()
			for range 6 {
				if err := proc.AddrOf[proto.Message](sup).Send(t.Context(), n, &testpb.Ping{}); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := actor.Children(t.Context(), n, sup); !errors.Is(err, actor.ErrBusy) {
				t.Fatalf("call during the wait: %v", err)
			}
			if err := within(t, stopped); err != nil {
				t.Fatal(err)
			}
			restarted(t, n, "crasher", crasher)
		})
	}
}

// A supervisor told to exit while it waits for a child handles nothing that
// came meanwhile, before its exit or after, taken from its mailbox or not: it
// stops its children and ends. Callers do not wait for that: they are answered
// ErrBusy, as ErrNoProc would say that it is gone.
// Guards I07, I09.
func TestAnExitDuringAStopComesBeforeWhatIsQueued(t *testing.T) {
	for name, order := range map[string]func(start, exit func()){
		"call after the exit": func(start, exit func()) { exit(); start() },
		"call queued":         func(start, exit func()) { start(); exit() },
		"call already taken":  func(start, exit func()) { start(); time.Sleep(60 * time.Millisecond); exit() },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				n := proctest.New(t, "a").Node("a")
				slow := actor.ChildFunc("slow", draining(80*time.Millisecond)) // past a poll, and short of ErrBusy
				rest := draining(90 * time.Millisecond)
				sup, err := actor.Supervise(n, actor.Spec{Children: []actor.ChildSpec{
					slow, actor.ChildFunc("", rest), actor.ChildFunc("", rest), actor.ChildFunc("", rest),
				}})
				if err != nil {
					t.Fatal(err)
				}
				down := watch(t, n, sup)
				stopped, answered := make(chan error, 1), make(chan error, 1)
				go func() { stopped <- actor.StopChild(t.Context(), n, sup, pidOf(t, n, "slow")) }()
				synctest.Wait()

				var ran atomic.Bool
				var exited time.Time
				order(func() {
					go func() {
						_, err := actor.StartChild(t.Context(), n, sup, actor.ChildFunc("late", func(p *P) error {
							ran.Store(true)
							return worker(p)
						}))
						answered <- err
					}()
					synctest.Wait()
				}, func() {
					exited = time.Now()
					if err := n.Exit(t.Context(), sup, "bye"); err != nil {
						t.Fatal(err)
					}
				})
				if err := within(t, stopped); err != nil {
					t.Fatal(err)
				}
				if err := within(t, answered); !errors.Is(err, actor.ErrBusy) || time.Since(exited) > 100*time.Millisecond {
					t.Fatalf("StartChild: %v after %v, want ErrBusy", err, time.Since(exited))
				}
				if d := within(t, down); d.Reason != "bye" {
					t.Fatalf("down %q", d.Reason)
				}
				if ran.Load() {
					t.Fatal("a child started after the supervisor was told to exit")
				}
			})
		})
	}
}

// A caller on a node whose dials hang, for proc's DialTimeout, does not hold
// up a supervisor stopping its children: the refusal waits for the dial, and
// the stop does not.
// Guards I07.
func TestARefusalToAnUnreachableNodeHoldsUpNoStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.NewWith(t, []proctest.Option{proctest.WithConfig(func(name string, cfg *proc.Config) {
			if name != "a" {
				return
			}
			cfg.Resolver = proc.ResolverFunc(func(ctx context.Context, _ string) (string, error) {
				<-ctx.Done()
				return "", ctx.Err()
			})
		})}, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		slow := draining(60 * time.Millisecond)
		sup, err := actor.Supervise(a, actor.Spec{Children: []actor.ChildSpec{
			actor.ChildFunc("", slow), actor.ChildFunc("", slow), actor.ChildFunc("", slow),
		}})
		if err != nil {
			t.Fatal(err)
		}
		down := watch(t, a, sup)
		start := time.Now()
		if err := a.Exit(t.Context(), sup, "bye"); err != nil {
			t.Fatal(err)
		}
		answered := make(chan error, 1)
		go func() {
			_, err := actor.Children(t.Context(), b, sup)
			answered <- err
		}()
		if d := within(t, down); d.Reason != "bye" || time.Since(start) > 200*time.Millisecond {
			t.Fatalf("%+v after %v", d, time.Since(start))
		}
		if err := within(t, answered); err == nil {
			t.Fatal("answered")
		}
	})
}

// Calls that come while a supervisor stops a child quickly are answered
// once it has, not refused.
// Guards I09.
func TestCallsDuringAQuickStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		n := c.Node("a")
		told := make(chan struct{})
		quick := func(p *P) error {
			<-p.Context().Done()
			close(told) // the supervisor now waits for it
			time.Sleep(60 * time.Millisecond)
			return nil
		}
		sup, err := actor.Supervise(n, actor.Spec{Children: []actor.ChildSpec{actor.ChildFunc("quick", quick)}})
		if err != nil {
			t.Fatal(err)
		}
		pid := pidOf(t, n, "quick")
		stopped := make(chan error, 1)
		go func() { stopped <- actor.StopChild(context.Background(), n, sup, pid) }()
		<-told
		started := make(chan error, 1)
		go func() {
			_, err := actor.StartChild(context.Background(), n, sup, actor.ChildFunc("", worker))
			started <- err
		}()
		// Once the call is queued, an event wakes the waiting supervisor, which
		// takes it, if it has not already.
		time.Sleep(10 * time.Millisecond)
		if _, err := n.Spawn(func(*P) error { return nil }); err != nil {
			t.Fatal(err)
		}
		if err := within(t, started); err != nil {
			t.Fatal(err)
		}
		if err := within(t, stopped); err != nil {
			t.Fatal(err)
		}
	})
}
