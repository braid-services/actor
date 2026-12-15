package actor_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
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

// reports answers Ping{N: 0} itself and every other call from a worker, with
// what fn returns for N.
type reports struct {
	w        *actor.Workers
	fn       func(ctx context.Context, wp *proc.Process[proto.Message], n int64) (*testpb.Pong, error)
	gate     chan struct{} // if set, received from before ReplyLater
	returned chan error    // if set, given what ReplyLater returned
}

func (r *reports) HandleCall(ctx context.Context, ping *testpb.Ping) (proto.Message, error) {
	if ping.GetN() == 0 {
		return &testpb.Pong{}, nil
	}
	if r.gate != nil {
		<-r.gate
	}
	err := r.w.ReplyLater(ctx, func(ctx context.Context) (*testpb.Pong, error) {
		return r.fn(ctx, proc.Self(ctx), ping.GetN())
	})
	if r.returned != nil {
		r.returned <- err
	}
	return nil, err
}

func (r *reports) HandleMessage(ctx context.Context, _ *testpb.Ping) error {
	return r.w.ReplyLater(ctx, func(context.Context) (*testpb.Pong, error) {
		panic("fn ran for a message that is not a call")
	})
}

func spawnReports(t *testing.T, n *proc.Node, r *reports) proc.Addr[*testpb.Ping] {
	t.Helper()
	addr, err := n.Spawn(actor.Run[*testpb.Ping](r))
	if err != nil {
		t.Fatal(err)
	}
	return addr
}

// Guards I19.
func TestReplyLaterAnswersBesideTheActor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		addr := spawnReports(t, n, &reports{w: actor.NewWorkers(2), fn: func(_ context.Context, _ *proc.Process[proto.Message], v int64) (*testpb.Pong, error) {
			time.Sleep(time.Second)
			return &testpb.Pong{N: v}, nil
		}})
		start := time.Now()
		answers := make(chan int64, 2)
		for v := range int64(2) {
			go func() {
				r, err := addr.Call[*testpb.Pong](t.Context(), n, &testpb.Ping{N: v + 1})
				if err != nil || time.Since(start) != time.Second {
					t.Errorf("call %d answered after %v: %v", v+1, time.Since(start), err)
				}
				answers <- r.GetN()
			}()
		}
		synctest.Wait()
		// Both run on workers, so the actor answers at once.
		if _, err := addr.Call[*testpb.Pong](t.Context(), n, &testpb.Ping{}); err != nil || time.Since(start) != 0 {
			t.Fatalf("the actor answered after %v: %v", time.Since(start), err)
		}
		// A third has no worker, and is refused at once.
		if _, err := addr.Call[*testpb.Pong](t.Context(), n, &testpb.Ping{N: 3}); !errors.Is(err, actor.ErrWorkersBusy) || time.Since(start) != 0 {
			t.Fatalf("a third call after %v: %v", time.Since(start), err)
		}
		if got := []int64{within(t, answers), within(t, answers)}; got[0]+got[1] != 3 {
			t.Fatalf("answers %v", got)
		}
		// Their places are free again.
		if r, err := addr.Call[*testpb.Pong](t.Context(), n, &testpb.Ping{N: 3}); err != nil || r.GetN() != 3 {
			t.Fatalf("after: %v %v", r, err)
		}
	})
}

func TestReplyLaterWorker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		var addr proc.Addr[*testpb.Ping]
		addr = spawnReports(t, n, &reports{w: actor.NewWorkers(1).Label("report"), fn: func(ctx context.Context, wp *proc.Process[proto.Message], v int64) (*testpb.Pong, error) {
			info, ok := n.Process(wp.PID())
			if !ok || info.Label != "report" || info.Parent != addr.PID() {
				return nil, fmt.Errorf("worker %+v", info)
			}
			// The actor is free to answer its own worker.
			if _, err := addr.Call[*testpb.Pong](ctx, wp, &testpb.Ping{}); err != nil {
				return nil, err
			}
			return &testpb.Pong{N: v}, nil
		}})
		if r, err := addr.Call[*testpb.Pong](t.Context(), n, &testpb.Ping{N: 1}); err != nil || r.GetN() != 1 {
			t.Fatalf("call: %v %v", r, err)
		}
	})
}

// labelled answers each call from a worker of w.Label(label); the worker
// sends its label on labels, then waits for release.
type labelled struct {
	w       *actor.Workers
	label   string
	labels  chan string
	release chan struct{}
}

func (*labelled) HandleMessage(context.Context, *testpb.Ping) error { return nil }

func (l *labelled) HandleCall(ctx context.Context, ping *testpb.Ping) (proto.Message, error) {
	return nil, l.w.Label(l.label).ReplyLater(ctx, func(ctx context.Context) (*testpb.Pong, error) {
		wp := proc.Self(ctx)
		info, _ := wp.Node().Process(wp.PID())
		l.labels <- info.Label
		<-l.release
		return &testpb.Pong{N: ping.GetN()}, nil
	})
}

// Guards I19.
func TestWorkersLabel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		l := &labelled{w: actor.NewWorkers(1), label: "report", labels: make(chan string, 1), release: make(chan struct{})}
		addr, err := n.Spawn(actor.Run[*testpb.Ping](l))
		if err != nil {
			t.Fatal(err)
		}
		answered := make(chan error, 1)
		go func() {
			_, err := addr.Call[*testpb.Pong](t.Context(), n, &testpb.Ping{N: 1})
			answered <- err
		}()
		if got := within(t, l.labels); got != "report" {
			t.Fatalf("label %q", got)
		}
		// The labelled Workers share their place.
		if _, err := addr.Call[*testpb.Pong](t.Context(), n, &testpb.Ping{N: 2}); !errors.Is(err, actor.ErrWorkersBusy) {
			t.Fatalf("a second call: %v", err)
		}
		close(l.release)
		if err := within(t, answered); err != nil {
			t.Fatal(err)
		}
		// Label made a copy: the actor's own Workers keep their label.
		addr = spawnReports(t, n, &reports{w: l.w, fn: func(_ context.Context, wp *proc.Process[proto.Message], v int64) (*testpb.Pong, error) {
			if info, _ := n.Process(wp.PID()); info.Label != "reply" {
				return nil, fmt.Errorf("label %q", info.Label)
			}
			return &testpb.Pong{N: v}, nil
		}})
		if _, err := addr.Call[*testpb.Pong](t.Context(), n, &testpb.Ping{N: 1}); err != nil {
			t.Fatal(err)
		}
		// A second call finds the one place free: the copy's worker gave it back.
		if _, err := addr.Call[*testpb.Pong](t.Context(), n, &testpb.Ping{N: 1}); err != nil {
			t.Fatal(err)
		}
	})
}

func TestWorkersLabelNotMade(t *testing.T) {
	defer func() {
		if r := recover(); r != "actor: Workers not made by NewWorkers" {
			t.Fatalf("recovered %v", r)
		}
	}()
	var w *actor.Workers
	w.Label("x")
}

func TestReplyLaterError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		addr := spawnReports(t, n, &reports{w: actor.NewWorkers(1), fn: func(context.Context, *proc.Process[proto.Message], int64) (*testpb.Pong, error) {
			return nil, errors.New("no report")
		}})
		if _, err := addr.Call[*testpb.Pong](t.Context(), n, &testpb.Ping{N: 1}); err == nil || err.Error() != "no report" {
			t.Fatalf("call: %v", err)
		}
	})
}

// Guards I19.
func TestReplyLaterPanic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, logs := logged(t)
		addr := spawnReports(t, n, &reports{w: actor.NewWorkers(1), fn: func(_ context.Context, _ *proc.Process[proto.Message], v int64) (*testpb.Pong, error) {
			if v == 1 {
				panic("boom")
			}
			return &testpb.Pong{N: v}, nil
		}})
		if _, err := addr.Call[*testpb.Pong](t.Context(), n, &testpb.Ping{N: 1}); err == nil || err.Error() != "panic: boom" {
			t.Fatalf("call: %v", err)
		}
		// The actor carries on, and the worker's slot is free again.
		if r, err := addr.Call[*testpb.Pong](t.Context(), n, &testpb.Ping{N: 2}); err != nil || r.GetN() != 2 {
			t.Fatalf("after the panic: %v %v", r, err)
		}
		synctest.Wait()
		if !strings.Contains(logs.String(), "process panicked") {
			t.Fatalf("the panic was not reported:\n%s", logs)
		}
	})
}

// Guards I19.
func TestReplyLaterGoexit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		addr := spawnReports(t, n, &reports{w: actor.NewWorkers(1), fn: func(_ context.Context, _ *proc.Process[proto.Message], v int64) (*testpb.Pong, error) {
			if v == 1 {
				runtime.Goexit()
			}
			return &testpb.Pong{N: v}, nil
		}})
		if _, err := addr.Call[*testpb.Pong](t.Context(), n, &testpb.Ping{N: 1}); err == nil || err.Error() != "actor: the worker ended without answering" {
			t.Fatalf("call: %v", err)
		}
		if r, err := addr.Call[*testpb.Pong](t.Context(), n, &testpb.Ping{N: 2}); err != nil || r.GetN() != 2 {
			t.Fatalf("after: %v %v", r, err)
		}
	})
}

// Guards I19.
func TestReplyLaterEndsWithTheActor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		ended := make(chan error, 1)
		addr := spawnReports(t, n, &reports{w: actor.NewWorkers(1), fn: func(ctx context.Context, _ *proc.Process[proto.Message], _ int64) (*testpb.Pong, error) {
			<-ctx.Done()
			ended <- context.Cause(ctx)
			return nil, ctx.Err()
		}})
		answered := make(chan error, 1)
		go func() {
			_, err := addr.Call[*testpb.Pong](t.Context(), n, &testpb.Ping{N: 1})
			answered <- err
		}()
		synctest.Wait()
		if err := n.Exit(t.Context(), addr, "bye"); err != nil {
			t.Fatal(err)
		}
		if err := within(t, answered); !errors.Is(err, proc.ErrNoProc) {
			t.Fatalf("call: %v", err)
		}
		if ee, ok := errors.AsType[*proc.ExitError](within(t, ended)); !ok || ee.Reason != "bye" {
			t.Fatalf("the worker ended with %v", ee)
		}
	})
}

// A worker that cannot be spawned, its node stopping, is ReplyLater's
// error, and gives its place back to the Workers, which an actor of
// another node may share.
// Guards I19.
func TestReplyLaterSpawnFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		n, b := c.Node("a"), c.Node("b")
		r := &reports{
			w: actor.NewWorkers(1),
			fn: func(context.Context, *proc.Process[proto.Message], int64) (*testpb.Pong, error) {
				panic("fn ran with no worker")
			},
			gate:     make(chan struct{}),
			returned: make(chan error, 1),
		}
		addr := spawnReports(t, n, r)
		other := spawnReports(t, b, &reports{w: r.w, fn: func(_ context.Context, _ *proc.Process[proto.Message], v int64) (*testpb.Pong, error) {
			return &testpb.Pong{N: v}, nil
		}})
		go func() { _, _ = addr.Call[*testpb.Pong](t.Context(), n, &testpb.Ping{N: 1}) }()
		synctest.Wait()
		go func() { _ = n.Stop(context.Background()) }()
		synctest.Wait()
		close(r.gate)
		if err := within(t, r.returned); !errors.Is(err, proc.ErrNodeStopped) {
			t.Fatalf("ReplyLater: %v", err)
		}
		if p, err := other.Call[*testpb.Pong](t.Context(), b, &testpb.Ping{N: 7}); err != nil || p.GetN() != 7 {
			t.Fatalf("a call on b: %v, %v", p, err)
		}
	})
}

// panicOnSpawn's OnSpawn panics for the first process it sees of label.
func panicOnSpawn(label string) proc.Hooks {
	var done atomic.Bool
	return proc.Hooks{OnSpawn: func(i proc.Info) {
		if i.Label == label && done.CompareAndSwap(false, true) {
			panic("a hook panics")
		}
	}}
}

// panicOnAttr's WithAttrs panics for the first logger given label=reply,
// which proc builds for a worker before it registers it.
type panicOnAttr struct {
	slog.Handler
	done atomic.Bool
}

func (h *panicOnAttr) WithAttrs(as []slog.Attr) slog.Handler {
	for _, a := range as {
		if a.Key == "label" && a.Value.String() == "reply" && h.done.CompareAndSwap(false, true) {
			panic("a log handler panics")
		}
	}
	return h
}

// A failed spawn returns its place without running fn, even if proc starts
// the worker after a spawn hook panics.
// Guards I19.
func TestReplyLaterSpawnPanics(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []proctest.Option
	}{
		{"after the start, in a hook", []proctest.Option{proctest.WithHooks(panicOnSpawn("reply")), proctest.WithLogger(slog.New(slog.DiscardHandler))}},
		{"before the start, in the logger", []proctest.Option{proctest.WithLogger(slog.New(&panicOnAttr{Handler: slog.DiscardHandler}))}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				n := proctest.NewWith(t, tc.opts, "a").Node("a")
				pong := func(_ context.Context, _ *proc.Process[proto.Message], v int64) (*testpb.Pong, error) {
					return &testpb.Pong{N: v}, nil
				}
				w := actor.NewWorkers(1)
				var ran atomic.Bool
				first := spawnReports(t, n, &reports{w: w, fn: func(context.Context, *proc.Process[proto.Message], int64) (*testpb.Pong, error) {
					ran.Store(true)
					return nil, nil
				}})
				_, _ = first.Call[*testpb.Pong](t.Context(), n, &testpb.Ping{N: 1})
				synctest.Wait()
				if ran.Load() {
					t.Fatal("a worker ran fn without a place after a spawn panic")
				}
				second := spawnReports(t, n, &reports{w: w, fn: pong})
				if p, err := second.Call[*testpb.Pong](t.Context(), n, &testpb.Ping{N: 2}); err != nil || p.GetN() != 2 {
					t.Fatalf("a call after the spawn panicked: %v, %v", p, err)
				}
				// The worker that answered exits; the second actor is all that is left.
				synctest.Wait()
				if info := n.Processes(); len(info) != 1 {
					t.Fatalf("left running: %+v", info)
				}
			})
		})
	}
}

func TestReplyLaterNotACall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		addr := spawnReports(t, n, &reports{w: actor.NewWorkers(1)})
		downs := watch(t, n, addr)
		_ = addr.Send(t.Context(), n, &testpb.Ping{N: 1})
		if d := within(t, downs); d.Reason != proc.ErrNotCall.Error() {
			t.Fatalf("%+v", d)
		}
	})
}

func TestReplyLaterZeroWorkers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, logs := logged(t)
		addr := spawnReports(t, n, &reports{w: &actor.Workers{}})
		downs := watch(t, n, addr)
		_, _ = addr.Call[*testpb.Pong](t.Context(), n, &testpb.Ping{N: 1})
		if d := within(t, downs); d.Reason != "panic: actor: Workers not made by NewWorkers" {
			t.Fatalf("%+v\n%s", d, logs)
		}
	})
}

func TestNewWorkersBelowOne(t *testing.T) {
	defer func() {
		if r := recover(); r != "actor: NewWorkers(0): n must be at least 1" {
			t.Fatalf("recovered %v", r)
		}
	}()
	actor.NewWorkers(0)
}
